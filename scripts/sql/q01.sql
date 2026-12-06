SELECT
  returnflag,
  linestatus,
  sum(CAST(quantity AS decimal(18,4))) AS sum_qty,
  sum(CAST(extendedprice AS decimal(18,4))) AS sum_base_price,
  sum(CAST(extendedprice AS decimal(18,4)) * (1 - CAST(discount AS decimal(18,4)))) AS sum_disc_price,
  sum(CAST(extendedprice AS decimal(18,4)) * (1 - CAST(discount AS decimal(18,4))) * (1 + CAST(tax AS decimal(18,4)))) AS sum_charge,
  count(*) AS count_order
FROM lineitem
WHERE shipdate <= DATE '1998-09-02'
GROUP BY returnflag, linestatus
ORDER BY returnflag, linestatus
