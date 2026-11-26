-- TPC-H schema used everywhere in this project (DuckDB exports and PostgreSQL).
--
-- Types are deliberately limited to BIGINT, DOUBLE PRECISION, VARCHAR and DATE so the engine
-- needs only four data types: every INTEGER becomes BIGINT, and every DECIMAL(15,2) becomes
-- DOUBLE PRECISION (results are compared with a small floating-point tolerance).
-- Column order matches the TPC-H specification and DuckDB's dbgen.

DROP TABLE IF EXISTS region;
CREATE TABLE region (
    r_regionkey BIGINT,
    r_name      VARCHAR,
    r_comment   VARCHAR
);

DROP TABLE IF EXISTS nation;
CREATE TABLE nation (
    n_nationkey BIGINT,
    n_name      VARCHAR,
    n_regionkey BIGINT,
    n_comment   VARCHAR
);

DROP TABLE IF EXISTS supplier;
CREATE TABLE supplier (
    s_suppkey   BIGINT,
    s_name      VARCHAR,
    s_address   VARCHAR,
    s_nationkey BIGINT,
    s_phone     VARCHAR,
    s_acctbal   DOUBLE PRECISION,
    s_comment   VARCHAR
);

DROP TABLE IF EXISTS customer;
CREATE TABLE customer (
    c_custkey    BIGINT,
    c_name       VARCHAR,
    c_address    VARCHAR,
    c_nationkey  BIGINT,
    c_phone      VARCHAR,
    c_acctbal    DOUBLE PRECISION,
    c_mktsegment VARCHAR,
    c_comment    VARCHAR
);

DROP TABLE IF EXISTS part;
CREATE TABLE part (
    p_partkey     BIGINT,
    p_name        VARCHAR,
    p_mfgr        VARCHAR,
    p_brand       VARCHAR,
    p_type        VARCHAR,
    p_size        BIGINT,
    p_container   VARCHAR,
    p_retailprice DOUBLE PRECISION,
    p_comment     VARCHAR
);

DROP TABLE IF EXISTS partsupp;
CREATE TABLE partsupp (
    ps_partkey    BIGINT,
    ps_suppkey    BIGINT,
    ps_availqty   BIGINT,
    ps_supplycost DOUBLE PRECISION,
    ps_comment    VARCHAR
);

DROP TABLE IF EXISTS orders;
CREATE TABLE orders (
    o_orderkey      BIGINT,
    o_custkey       BIGINT,
    o_orderstatus   VARCHAR,
    o_totalprice    DOUBLE PRECISION,
    o_orderdate     DATE,
    o_orderpriority VARCHAR,
    o_clerk         VARCHAR,
    o_shippriority  BIGINT,
    o_comment       VARCHAR
);

DROP TABLE IF EXISTS lineitem;
CREATE TABLE lineitem (
    l_orderkey      BIGINT,
    l_partkey       BIGINT,
    l_suppkey       BIGINT,
    l_linenumber    BIGINT,
    l_quantity      DOUBLE PRECISION,
    l_extendedprice DOUBLE PRECISION,
    l_discount      DOUBLE PRECISION,
    l_tax           DOUBLE PRECISION,
    l_returnflag    VARCHAR,
    l_linestatus    VARCHAR,
    l_shipdate      DATE,
    l_commitdate    DATE,
    l_receiptdate   DATE,
    l_shipinstruct  VARCHAR,
    l_shipmode      VARCHAR,
    l_comment       VARCHAR
);
