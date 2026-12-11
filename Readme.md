dim_customer_attribute joins dim_person/dim_member from the BI Analytics mart (not SODM). In Databricks they only exist as Redshift copies (bi_analytics_redshift_tst.bicom: person 1.1M rows, member 154K, last updated Oct 19). Options: (a) point to that copy for now (needs its refresh fixed), (b) keep the keys at -1, (c) add those dims to the SODM scope. Which do you prefer?

