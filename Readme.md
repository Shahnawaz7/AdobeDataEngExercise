Hi Isaac, dim_product_attribute is done in TST and reconciles with prod: 26,879 D365 items vs 26,909 in prod (the 30 difference is newer items not yet in TST D365). A few things for your review:

1. Junk rows in prod: 942 rows (535 blank item numbers inserted nightly Jul 2025 – Oct 2026, plus 391 item "0" and 16 item "1" from the initial load). The source is clean now and no fact rows use them, so they're safe to delete from prod if you want. Our version filters them out.
2. RSEVL: only FG/program items get RSEVL; specimens and other types stay blank (same in prod). Should specimen items inherit RSEVL from their program, or is blank correct?
3. Freight row: added it (it came from the initial-load proc). GL key is -1 for now until dim_gl_coa is loaded.