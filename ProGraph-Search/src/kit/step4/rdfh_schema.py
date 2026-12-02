"""A ProGraph schema publishing the eight TPC-H tables as RDF in the rdfh
vocabulary of the TPC-H SPARQL query set (the tpch-sparql checkout's
vocab/), read straight from the tables: no ETL.

Each table is a label whose rows are typed rdfh:<table> and named
http://lod2.eu/schemas/rdfh/<table>/<key>, a composite key joined by "_"
(lineitem/<l_orderkey>_<l_linenumber>; vocab/subjects.csv). Each column is a
datatype predicate rdfh:<name>, and each foreign key an object predicate
(rdfh:l_has_order and the like) read as a relationship from the same table
(vocab/mapping.csv). A customer, supplier, part, nation and region also
has an rdfs:label, its name. The money and quantity columns are xsd:decimal, the
dates xsd:date, the keys and counts xsd:integer.

`build_schema(table)` takes the function that names each table where it
lives: the bare name for DuckDB and Spark, `samples.tpch.<name>` on a
Databricks warehouse.

Each table's key is declared `keys: trusted`: TPC-H's keys are unique by the
benchmark's definition and dbgen's data, though the tables (`samples.tpch`
among them) declare no constraint, so without it every scan keeps a check a
key makes unnecessary. `build_schema(trust=None)` builds the mapping without
them, as timing records before this change ran.
"""

from __future__ import annotations

from typing import Callable, Dict, List, Optional, Tuple

from prograph.schema import GraphSchema, NodeMapping, PredicateKind, PredicateMapping, RelationshipMapping

RDFH = "http://lod2.eu/schemas/rdfh#"
INST = "http://lod2.eu/schemas/rdfh/"
RDFS_LABEL = "http://www.w3.org/2000/01/rdf-schema#label"
# The column a row's rdfs:label reads (vocab/mapping.csv).
LABELS = {"customer": "c_name", "supplier": "s_name", "part": "p_name", "nation": "n_name", "region": "r_name"}
XSD = "http://www.w3.org/2001/XMLSchema#"

# table: (label, key columns, [(column, property, range)]). A range is an
# xsd local name for a datatype predicate, or a table for an object one.
TABLES: Dict[str, Tuple[str, List[str], List[Tuple[str, str, str]]]] = {
    "customer": (
        "Customer",
        ["c_custkey"],
        [
            ("c_custkey", "c_custkey", "integer"),
            ("c_name", "c_name", "string"),
            ("c_address", "c_address", "string"),
            ("c_nationkey", "c_has_nation", "nation"),
            ("c_phone", "c_phone", "string"),
            ("c_acctbal", "c_acctbal", "decimal"),
            ("c_mktsegment", "c_mktsegment", "string"),
            ("c_comment", "c_comment", "string"),
        ],
    ),
    "lineitem": (
        "Lineitem",
        ["l_orderkey", "l_linenumber"],
        [
            ("l_orderkey", "l_has_order", "orders"),
            ("l_partkey", "l_has_part", "part"),
            ("l_suppkey", "l_has_supplier", "supplier"),
            ("l_linenumber", "l_linenumber", "integer"),
            ("l_quantity", "l_linequantity", "decimal"),
            ("l_extendedprice", "l_lineextendedprice", "decimal"),
            ("l_discount", "l_linediscount", "decimal"),
            ("l_tax", "l_linetax", "decimal"),
            ("l_returnflag", "l_returnflag", "string"),
            ("l_linestatus", "l_linestatus", "string"),
            ("l_shipdate", "l_shipdate", "date"),
            ("l_commitdate", "l_commitdate", "date"),
            ("l_receiptdate", "l_receiptdate", "date"),
            ("l_shipinstruct", "l_shipinstruct", "string"),
            ("l_shipmode", "l_shipmode", "string"),
            ("l_comment", "l_comment", "string"),
        ],
    ),
    "nation": (
        "Nation",
        ["n_nationkey"],
        [
            ("n_name", "n_name", "string"),
            ("n_regionkey", "n_has_region", "region"),
            ("n_comment", "n_comment", "string"),
        ],
    ),
    "orders": (
        "Orders",
        ["o_orderkey"],
        [
            ("o_orderkey", "o_orderkey", "integer"),
            ("o_custkey", "o_has_customer", "customer"),
            ("o_orderstatus", "o_orderstatus", "string"),
            ("o_totalprice", "o_ordertotalprice", "decimal"),
            ("o_orderdate", "o_orderdate", "date"),
            ("o_orderpriority", "o_orderpriority", "string"),
            ("o_clerk", "o_clerk", "string"),
            ("o_shippriority", "o_shippriority", "integer"),
            ("o_comment", "o_comment", "string"),
        ],
    ),
    "part": (
        "Part",
        ["p_partkey"],
        [
            ("p_partkey", "p_partkey", "integer"),
            ("p_name", "p_name", "string"),
            ("p_mfgr", "p_mfgr", "string"),
            ("p_brand", "p_brand", "string"),
            ("p_type", "p_type", "string"),
            ("p_size", "p_size", "integer"),
            ("p_container", "p_container", "string"),
            ("p_retailprice", "p_retailprice", "decimal"),
            ("p_comment", "p_comment", "string"),
        ],
    ),
    "partsupp": (
        "Partsupp",
        ["ps_partkey", "ps_suppkey"],
        [
            ("ps_partkey", "ps_has_part", "part"),
            ("ps_suppkey", "ps_has_supplier", "supplier"),
            ("ps_availqty", "ps_availqty", "integer"),
            ("ps_supplycost", "ps_supplycost", "decimal"),
            ("ps_comment", "ps_comment", "string"),
        ],
    ),
    "region": ("Region", ["r_regionkey"], [("r_name", "r_name", "string"), ("r_comment", "r_comment", "string")]),
    "supplier": (
        "Supplier",
        ["s_suppkey"],
        [
            ("s_suppkey", "s_suppkey", "integer"),
            ("s_name", "s_name", "string"),
            ("s_address", "s_address", "string"),
            ("s_nationkey", "s_has_nation", "nation"),
            ("s_phone", "s_phone", "string"),
            ("s_acctbal", "s_acctbal", "decimal"),
            ("s_comment", "s_comment", "string"),
        ],
    ),
}
DATATYPES = {"integer", "decimal", "string", "date"}


def build_schema(table: Callable[[str], str] = lambda name: name, trust: Optional[str] = "trusted") -> GraphSchema:
    """The rdfh schema over the eight tables, each named by `table`, each key declared `trust`."""
    schema = GraphSchema()
    schema.add_prefix("rdfh", RDFH)
    for name, (label, keys, columns) in TABLES.items():
        schema.add_node_mapping(
            NodeMapping(
                source_table=table(name),
                label=label,
                id_column=keys if len(keys) > 1 else keys[0],
                property_columns={
                    **{prop: col for col, prop, rng in columns if rng in DATATYPES},
                    **({"label": LABELS[name]} if name in LABELS else {}),
                },
                iri_template=INST + name + "/" + "_".join("{%s}" % k for k in keys),
                class_iri=RDFH + name,
                keys=trust,
            )
        )
    for name, (label, keys, columns) in TABLES.items():
        if name in LABELS:
            schema.add_predicate_mapping(
                PredicateMapping(
                    predicate_iri=RDFS_LABEL, kind=PredicateKind.DATATYPE, node_label=label, property_name="label"
                )
            )
        for col, prop, rng in columns:
            if rng in DATATYPES:
                schema.add_predicate_mapping(
                    PredicateMapping(
                        predicate_iri=RDFH + prop,
                        kind=PredicateKind.DATATYPE,
                        node_label=label,
                        property_name=prop,
                        datatype=None if rng == "string" else XSD + rng,
                    )
                )
                continue
            rel_type = prop.upper()
            schema.add_relationship_mapping(
                RelationshipMapping(
                    source_table=table(name),
                    rel_type=rel_type,
                    start_node_label=label,
                    start_id_column=keys if len(keys) > 1 else keys[0],
                    end_node_label=TABLES[rng][0],
                    end_id_column=col,
                )
            )
            schema.add_predicate_mapping(
                PredicateMapping(predicate_iri=RDFH + prop, kind=PredicateKind.OBJECT, relationship_type=rel_type)
            )
    return schema
