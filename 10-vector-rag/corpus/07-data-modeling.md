---
title: Data Modeling
topic: modeling
---
# Data Modeling
Data modeling shapes raw records into structures that answer business questions reliably. In analytics, dimensional modeling remains the default: fact tables hold measurable events at a declared grain, and dimension tables hold the descriptive context used to slice those facts.
## Grain first
Declare the grain before writing any SQL: one row per order line, one row per claim, one row per patient encounter. Every measure and key must be consistent with that grain, or aggregates will double-count. Surrogate keys insulate the warehouse from source-system key changes, and conformed dimensions let facts from different processes share the same customer, date, and product definitions.
## Slowly changing dimensions
Type 1 overwrites history and keeps only the current value. Type 2 inserts a new row with effective dates so reports can answer both what is true now and what was true at the time of the event. Choose per attribute: a corrected typo is Type 1, a member's plan change is Type 2. Document the choice; silent overwrites destroy auditability.
