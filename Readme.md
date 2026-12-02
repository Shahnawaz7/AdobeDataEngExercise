# CAP SODM Redshift -> Databricks conversion rules
- bid365stg.adl_<words_with_underscores> -> d365_tst.default.<wordswithoutunderscores> (drop adl_ and all underscores), e.g. bid365stg.adl_global_option_set_metadata -> d365_tst.default.globaloptionsetmetadata
- bicom.<table> -> cap_enterprise_data_tst.common_silver.<table>
- bisol.<table> -> cap_enterprise_data_tst.sodm_silver.<table>
- bistg.stg_* / Excel, Salesforce, Oracle staging -> d365_tst.external_staging.<table>, except stg_sol_sales_order -> cap_enterprise_data_tst.sodm_silver.stg_sol_sales_order
- Procedure names must be three-part: cap_enterprise_data_tst.common_silver.<proc> (bicom) or cap_enterprise_data_tst.sodm_silver.<proc> (bisol)
- sysdate / getdate() -> current_timestamp(); set timezone lines -> remove and add a TODO comment about America/Chicago
- Insert + update of the same target -> a single MERGE INTO
- Deduplicate every MERGE source on the join key (Redshift UPDATE...FROM tolerated duplicates, MERGE does not)
- Surrogate keys: if the key is not supplied, generate with max(key) + row_number() and add a TODO comment (identity columns pending decision)
- Never leave any reference to bicom, bisol, bistg or bid365stg in the output




## Indetification of revenue from search lead

    
