#!/usr/bin/env python3
"""Writes a scenario that times ALTER TABLE statements on tables of the prod dump.

  alter.py --input-dir DIR --output FILE

Each command runs as its own `sql` directive on 12 tables: 10 plain tables on a ladder of tablet
counts and 2 partitioned parents (1 partition and 12 partitions); set_storage_parameter runs on
the plain tables only. A command has its own tables
where the dump has enough of that size; the others are shared, and every command uses its own
column and constraint names, so the order of commands on a shared table does not matter. The
`setup` phase adds the columns that DROP COLUMN, RENAME COLUMN and ALTER COLUMN TYPE work on.
Nothing is undone: run it with --from_snapshot and without --snapshot_dir.
"""

import argparse
import os
import re
import sys
from collections import Counter, defaultdict

DUMP = "extracted_YSQLDump"
# Tablet counts of the plain tables each command runs on.
LADDER = [1, 4, 8, 16, 48, 84, 109, 172, 196, 210]
PARTITION_COUNTS = [1, 12]
# A partitioned parent has no storage parameters.
PLAIN_ONLY = {"set_storage_parameter"}

# (phase, statement, setup statement or None). {n} number of the table in its set (an index name
# must be unique in its schema), {t} table, {pk} primary key constraint name,
# {pkdef} its definition, {pkcols} its columns. One entry = one set of tables, so
# drop_primary_key and add_primary_key share a set.
COMMAND_SETS = [
    [("set_storage_parameter", "ALTER TABLE {t} SET (fillfactor = 90);", None)],
    [("add_check_constraint", "ALTER TABLE {t} ADD CONSTRAINT mlb_chk CHECK (true);", None)],
    [("enable_row_level_security", "ALTER TABLE {t} ENABLE ROW LEVEL SECURITY;", None)],
    [("add_column", "ALTER TABLE {t} ADD COLUMN mlb_add integer;", None)],
    [("drop_column", "ALTER TABLE {t} DROP COLUMN mlb_drop;",
      "ALTER TABLE {t} ADD COLUMN mlb_drop integer;")],
    [("rename_column", "ALTER TABLE {t} RENAME COLUMN mlb_ren TO mlb_ren2;",
      "ALTER TABLE {t} ADD COLUMN mlb_ren integer;")],
    [("add_unique_constraint", "ALTER TABLE {t} ADD CONSTRAINT mlb_uq_{n} UNIQUE ({pkcols});", None)],
    [("alter_column_type", "ALTER TABLE {t} ALTER COLUMN mlb_type TYPE bigint;",
      "ALTER TABLE {t} ADD COLUMN mlb_type integer;")],
    [("add_column_volatile_default",
      "ALTER TABLE {t} ADD COLUMN mlb_rand double precision DEFAULT random();", None)],
    [("drop_primary_key", "ALTER TABLE {t} DROP CONSTRAINT {pk};", None),
     ("add_primary_key", "ALTER TABLE {t} ADD CONSTRAINT {pk} PRIMARY KEY ({pkdef});", None)],
]


def read_tables(dump):
    """Returns ({name: dict(split, pk, pkdef, parent)}, {parent: [children]})."""
    text = open(dump, errors="replace").read()
    tables = {}
    create = re.compile(
        r"^CREATE TABLE (\S+) \((.*?)\)\n?(PARTITION BY [^\n;]*)?\s*(?:SPLIT INTO (\d+) TABLETS)?;",
        re.S | re.M)
    for m in create.finditer(text):
        name, body, partition_by, split = m.groups()
        pk = re.search(r"CONSTRAINT (\S+) PRIMARY KEY\s*\((.*)\)\s*$",
                       body.strip().split("\n")[-1].strip())
        if not pk or not split:
            continue
        tables[name] = dict(split=int(split), pk=pk.group(1), pkdef=pk.group(2),
                            parent=bool(partition_by))
    children = defaultdict(list)
    for parent, child in re.findall(r"^ALTER TABLE ONLY (\S+) ATTACH PARTITION (\S+)", text, re.M):
        children[parent].append(child)
    return tables, children


def pk_columns(pkdef):
    cols = [re.sub(r"\s+(HASH|ASC|DESC)$", "", c.strip().strip("()").strip())
            for c in pkdef.replace("(", "").replace(")", "").split(",")]
    return ", ".join(cols)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input-dir", required=True, help=f"prepare.py's output dir, with {DUMP}")
    parser.add_argument("--output", required=True, help="scenario file to write")
    args = parser.parse_args()

    tables, children = read_tables(os.path.join(args.input_dir, DUMP))
    is_child = {c for kids in children.values() for c in kids}
    plain = defaultdict(list)
    for name in sorted(tables):
        if not tables[name]["parent"] and name not in is_child:
            plain[tables[name]["split"]].append(name)
    parents = defaultdict(list)
    for name in sorted(tables):
        if tables[name]["parent"] and all(c in tables for c in children[name]):
            parents[len(children[name])].append(name)

    def describe(name):
        if not tables[name]["parent"]:
            return f"plain, {tables[name]['split']} tablets"
        sizes = Counter(tables[c]["split"] for c in children[name])
        return f"parent, {len(children[name])} partitions, tablets per partition: " + ", ".join(
            f"{n} x {s}" for s, n in sorted(sizes.items()))

    # Table set i takes the i-th table of each size, wrapping when the dump has fewer.
    sets = []
    for i in range(len(COMMAND_SETS)):
        picked = [plain[size][i % len(plain[size])] for size in LADDER]
        picked += [parents[count][i % len(parents[count])] for count in PARTITION_COUNTS]
        sets.append(picked)

    def fill(statement, name, n=0):
        t = tables[name]
        return statement.format(n=n, t=name, pk=t["pk"], pkdef=t["pkdef"], pkcols=pk_columns(t["pkdef"]))

    out = [f"# Generated by alter.py from {DUMP}. One ALTER TABLE per directive.",
           "# Run with --from_snapshot and without --snapshot_dir: nothing is undone.",
           "database globaldb", "", "mark setup"]
    done = set()
    for commands, picked in zip(COMMAND_SETS, sets):
        for _, _, setup in commands:
            for name in picked:
                if setup and (setup, name) not in done:
                    done.add((setup, name))
                    out.append("sql: " + fill(setup, name))
    for commands, picked in zip(COMMAND_SETS, sets):
        for phase, statement, _ in commands:
            out += ["", f"mark {phase}"]
            for n, name in enumerate(picked):
                if tables[name]["parent"] and phase in PLAIN_ONLY:
                    continue
                out += [f"# {describe(name)}", "sql: " + fill(statement, name, n)]
    out += ["", "mark end"]
    with open(args.output, "w") as f:
        f.write("\n".join(out) + "\n")

    shared = Counter(name for picked in sets for name in picked)
    print(f"{args.output}: {sum(1 for l in out if l.startswith('sql:'))} statements, "
          f"{sum(len(c) for c in COMMAND_SETS)} commands, "
          f"{sum(1 for n in shared.values() if n > 1)} tables shared between commands",
          file=sys.stderr)


if __name__ == "__main__":
    main()
