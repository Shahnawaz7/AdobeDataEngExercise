Michael Wang clean-up – done (TST, UAT, Prod)

• UAT: 6 jobs had him as owner. They're now owned by cap-databricks-sda-nonprod (run-as unchanged): bi-analytics-redshift-extraction, d365-ingestion, informix-delta-sync, informix-ingestion, mcc-postgresql-delta-sync, scores_prod_table_creation.
• TST and Prod: jobs were already owned by the SPs.
• Notifications: removed his email from failure alerts, including Prod d365_prod_ingestion.
• No job uses notebooks from his user folder (all Git). No UC objects owned by him that I can see. @Savio, could a metastore admin confirm? Then his account can be removed.

Follow-ups:

1. UAT d365-ingestion has no failure notifications. OK to add an on-failure email for our team?