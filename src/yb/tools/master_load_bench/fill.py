#!/usr/bin/env python3
"""Writes a scenario that adds filler tables shaped like the dump's until the cluster holds a
target number of tablets.

  fill.py --input-dir DIR --snapshot DIR --output FILE [--target 200000] [--us-east1-share 0.87]
          [--seed 1] [--names FILE]

Two shapes, taken from two regional tablespaces of the dump in --input-dir:

  us-east1  a plain table, tablet count and each index's tablet count drawn from that
            tablespace's SPLIT INTO histogram, index count drawn from its indexes-per-table
            histogram
  us-east4  a partitioned parent with one child, child and indexes at 4 tablets, index count
            drawn from that tablespace's histogram, the child's pkey attached to the parent's

Every table gets the owner, the grants (on parent and child for us-east4) and a
pg_restore_relation_stats call per relation, as in the dump. Tables are added by region so the
new tablets split --us-east1-share : rest, until the --snapshot registry's tablet count plus the
new tablets reaches --target. Tables of the same shape share one `sql count=N` block.

The database, the owner, the granted roles, the tablespaces and the schemas must exist in the
cluster the scenario runs on, so they are the dump's. They are not in this file: give them in
--names (default: fill_names.json in --input-dir), a JSON object with the keys of NAMES below.
A key that the file does not have keeps the placeholder of NAMES.
"""

import argparse
import json
import os
import random
import re
import sys
from collections import Counter

DUMP = "extracted_YSQLDump"
REGISTRY = "hollow_tablets.txt"
NAMES_FILE = "fill_names.json"
# Placeholders. The names of a real dump come from --names.
NAMES = {
    "database": "yugabyte",
    "owner": "fill_owner",
    # (privileges, role) of each GRANT a table gets.
    "grants": [
        ["SELECT", "role_1"], ["SELECT", "role_2"], ["SELECT", "role_3"], ["SELECT", "role_4"],
        ["ALL", "role_5"], ["SELECT", "role_6"], ["SELECT,INSERT,DELETE,UPDATE", "role_7"],
        ["SELECT", "role_8"], ["SELECT", "role_9"], ["SELECT", "role_10"], ["SELECT", "role_11"],
        ["SELECT,INSERT,DELETE,UPDATE", "role_12"], ["SELECT", "role_13"], ["SELECT", "role_14"],
        ["SELECT,INSERT,DELETE,UPDATE", "role_15"],
    ],
    "us-east1": {"tablespace": "regional_tablespace_1", "schema": "public"},
    "us-east4": {"tablespace": "regional_tablespace_2", "parent_schema": "fill_parent",
                 "schema": "fill_child"},
}
# One index key per index slot; a table never gets more than len(INDEX_KEYS) indexes.
INDEX_KEYS = [
    ("group_id", "group_id HASH"),
    ("state", "state HASH, created_at ASC"),
    ("ref_a_id", "ref_a_id HASH"),
    ("group_id_updated_at", "group_id HASH, updated_at ASC"),
    ("token", "token HASH"),
    ("name", "name HASH"),
    ("ref_b_id", "ref_b_id HASH, id ASC"),
    ("group_id_state", "group_id HASH, state ASC, created_at DESC"),
    ("created_at", "created_at HASH"),
]
COLUMNS = [
    "id bigint NOT NULL",
    "group_id bigint NOT NULL",
    "ref_a_id bigint",
    "ref_b_id bigint",
    "token character varying(255)",
    "name character varying(255)",
    "state character varying(255)",
    "created_at timestamp without time zone DEFAULT now() NOT NULL",
    "updated_at timestamp without time zone DEFAULT now() NOT NULL",
]


def load_names(path):
    """NAMES with the keys of the JSON file at `path`, when the file is there."""
    names = json.loads(json.dumps(NAMES))
    if os.path.exists(path):
        for key, value in json.load(open(path)).items():
            if key not in names:
                sys.exit(f"{path}: unknown key {key}")
            if isinstance(names[key], dict):
                names[key].update(value)
            else:
                names[key] = value
    return names


class Histograms:
    """Per-tablespace SPLIT INTO counts of tables and indexes, and indexes per table."""

    def __init__(self, dump):
        self.table_splits = {}
        self.index_splits = {}
        self.indexes_per_table = {}
        tablespace = None
        pending = None
        table_tablespace = {}
        index_count = Counter()
        for line in open(dump):
            m = re.search(r"SET default_tablespace = (\w+)", line)
            if m:
                tablespace = m.group(1)
                continue
            m = re.match(r"\s*CREATE TABLE (\S+)", line)
            if m:
                table_tablespace[m.group(1)] = tablespace
                pending = (self.table_splits, tablespace)
            m = re.match(r"\s*CREATE (?:UNIQUE )?INDEX (?:NONCONCURRENTLY )?\S+ ON (?:ONLY )?(\S+)",
                         line)
            if m:
                index_count[m.group(1)] += 1
                pending = (self.index_splits, tablespace)
            m = re.search(r"SPLIT INTO (\d+) TABLETS", line)
            if m and pending:
                pending[0].setdefault(pending[1], Counter())[int(m.group(1))] += 1
                pending = None
        for table, ts in table_tablespace.items():
            self.indexes_per_table.setdefault(ts, Counter())[index_count[table]] += 1

    @staticmethod
    def draw(rng, counter):
        values, weights = zip(*sorted(counter.items()))
        return rng.choices(values, weights)[0]


def columns(*extra):
    return [f"    {c}," for c in COLUMNS + list(extra)]


def grants(names, table):
    return [f"GRANT {priv} ON TABLE {table} TO {role};" for priv, role in names["grants"]]


def stats(schema, relname):
    return (f"SELECT * FROM pg_catalog.pg_restore_relation_stats('version', '150012'::integer, "
            f"'schemaname', '{schema}', 'relname', '{relname}', 'relpages', '0'::integer, "
            f"'reltuples', '0'::real, 'relallvisible', '0'::integer);")


def us_east1_block(names, name, table_split, index_splits):
    r = names["us-east1"]
    table = f"{r['schema']}.{name}"
    out = [f"SET default_tablespace = {r['tablespace']};",
           f"CREATE TABLE {table} (", *columns(),
           f"    CONSTRAINT {name}_pkey PRIMARY KEY((id) HASH)", ")",
           f"SPLIT INTO {table_split} TABLETS;",
           f"ALTER TABLE {table} OWNER TO {names['owner']};",
           stats(r["schema"], name)]
    for (suffix, key), split in zip(INDEX_KEYS, index_splits):
        out.append(f"CREATE INDEX NONCONCURRENTLY idx_{name}_{suffix} ON {table} USING lsm ({key}) "
                   f"SPLIT INTO {split} TABLETS;")
        out.append(stats(r["schema"], f"idx_{name}_{suffix}"))
    out += grants(names, table)
    return out


def us_east4_block(names, name, num_indexes):
    r = names["us-east4"]
    parent = f"{r['parent_schema']}.{name}"
    child = f"{r['schema']}.{name}"
    # The session stays open across the block's sends, so the parent's tablespace is reset to the
    # database default every time.
    out = ["RESET default_tablespace;",
           f"CREATE TABLE {parent} (", *columns("part smallint NOT NULL"),
           f"    CONSTRAINT {name}_pkey PRIMARY KEY((group_id) HASH, id ASC, part ASC)", ")",
           "PARTITION BY LIST (part);",
           f"ALTER TABLE {parent} OWNER TO {names['owner']};",
           stats(r["parent_schema"], name),
           f"SET default_tablespace = {r['tablespace']};",
           f"CREATE TABLE {child} (", *columns("part smallint NOT NULL"),
           f"    CONSTRAINT {name}_pkey PRIMARY KEY((group_id) HASH, id ASC, part ASC)", ")",
           "SPLIT INTO 4 TABLETS;",
           f"ALTER TABLE {child} OWNER TO {names['owner']};",
           f"ALTER TABLE ONLY {parent} ATTACH PARTITION {child} FOR VALUES IN ('1');",
           f"ALTER INDEX {parent}_pkey ATTACH PARTITION {child}_pkey;",
           stats(r["schema"], name)]
    for suffix, key in INDEX_KEYS[:num_indexes]:
        out.append(f"CREATE INDEX NONCONCURRENTLY idx_{name}_{suffix} ON {child} USING lsm ({key}) "
                   f"SPLIT INTO 4 TABLETS;")
        out.append(stats(r["schema"], f"idx_{name}_{suffix}"))
    out += grants(names, parent) + grants(names, child)
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input-dir", required=True, help=f"prepare.py's output dir, with {DUMP}")
    parser.add_argument("--snapshot", required=True,
                        help=f"snapshot dir the scenario will run from; its {REGISTRY} gives the "
                             "starting tablet count")
    parser.add_argument("--output", required=True, help="scenario file to write")
    parser.add_argument("--target", type=int, default=200000, help="total tablets to reach")
    parser.add_argument("--us-east1-share", type=float, default=0.87,
                        help="share of the new tablets that go to us-east1")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--names", help=f"JSON file with the names of the dump; default "
                                        f"{NAMES_FILE} in --input-dir")
    args = parser.parse_args()

    dump = os.path.join(args.input_dir, DUMP)
    registry = os.path.join(args.snapshot, REGISTRY)
    for path in (dump, registry):
        if not os.path.exists(path):
            sys.exit(f"{path} not found")
    start = sum(1 for _ in open(registry))
    if start >= args.target:
        sys.exit(f"{registry} already has {start} tablets, target is {args.target}")

    names = load_names(args.names or os.path.join(args.input_dir, NAMES_FILE))
    hist = Histograms(dump)
    e1 = names["us-east1"]["tablespace"]
    e4 = names["us-east4"]["tablespace"]
    for tablespace in (e1, e4):
        if tablespace not in hist.table_splits:
            sys.exit(f"{dump} has no table in tablespace {tablespace}: give the tablespaces of "
                     f"the dump in --names")
    rng = random.Random(args.seed)
    shapes = Counter()
    added = {"us-east1": 0, "us-east4": 0}
    while start + sum(added.values()) < args.target:
        total = sum(added.values())
        if added["us-east1"] <= args.us_east1_share * total:
            num_indexes = min(Histograms.draw(rng, hist.indexes_per_table[e1]), len(INDEX_KEYS))
            table_split = Histograms.draw(rng, hist.table_splits[e1])
            index_splits = tuple(Histograms.draw(rng, hist.index_splits[e1])
                                 for _ in range(num_indexes))
            shapes[("us-east1", table_split, index_splits)] += 1
            added["us-east1"] += table_split + sum(index_splits)
        else:
            num_indexes = min(Histograms.draw(rng, hist.indexes_per_table[e4]), len(INDEX_KEYS))
            shapes[("us-east4", num_indexes)] += 1
            added["us-east4"] += 4 * (1 + num_indexes)

    tables = {r: sum(n for s, n in shapes.items() if s[0] == r) for r in added}
    with open(args.output, "w") as out:
        out.write(f"# Written by fill.py --target={args.target} --us-east1-share={args.us_east1_share} "
                  f"--seed={args.seed} from {os.path.abspath(args.snapshot)} ({start} tablets).\n")
        for r in added:
            out.write(f"# {r}: {tables[r]} tables, {added[r]} tablets\n")
        out.write(f"# total after: {start + sum(added.values())} tablets\n")
        out.write(f"database {names['database']}\n")
        for region in added:
            out.write(f"\nmark fill_{region.replace('-', '_')}\n")
            group = 0
            for shape, count in sorted(shapes.items(), key=str):
                if shape[0] != region:
                    continue
                group += 1
                name = f"fill_{region.replace('-', '_')}_{group}_@seq()"
                if region == "us-east1":
                    lines = us_east1_block(names, name, shape[1], shape[2])
                else:
                    lines = us_east4_block(names, name, shape[1])
                out.write(f"sql count={count}: <<\n")
                out.write("".join(f"  {line}\n" for line in lines))
                out.write(">>\n")
        out.write("\nmark fill_done\n")
    for r in added:
        print(f"{r}: {tables[r]} tables, {added[r]} tablets")
    print(f"total after: {start + sum(added.values())} tablets, {len(shapes)} blocks -> {args.output}")


if __name__ == "__main__":
    main()
