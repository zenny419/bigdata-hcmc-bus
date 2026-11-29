CREATE SCHEMA IF NOT EXISTS iceberg.tpch_sf10;
CREATE TABLE iceberg.tpch_sf10.region   AS SELECT * FROM tpch.sf10.region;
CREATE TABLE iceberg.tpch_sf10.nation   AS SELECT * FROM tpch.sf10.nation;
CREATE TABLE iceberg.tpch_sf10.supplier AS SELECT * FROM tpch.sf10.supplier;
CREATE TABLE iceberg.tpch_sf10.customer AS SELECT * FROM tpch.sf10.customer;
CREATE TABLE iceberg.tpch_sf10.part     AS SELECT * FROM tpch.sf10.part;
CREATE TABLE iceberg.tpch_sf10.partsupp AS SELECT * FROM tpch.sf10.partsupp;
CREATE TABLE iceberg.tpch_sf10.orders   AS SELECT * FROM tpch.sf10.orders;
CREATE TABLE iceberg.tpch_sf10.lineitem AS SELECT * FROM tpch.sf10.lineitem;
