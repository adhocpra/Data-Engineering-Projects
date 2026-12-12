---
title: Data Governance and Lineage
topic: governance
---
# Data Governance and Lineage
Data governance is the set of controls that decide who can access which data, for what purpose, and with what accountability. In regulated industries like healthcare and finance, governance is not paperwork; it is the difference between an audit finding and a clean review.
## Lineage and catalogs
Column-level lineage records where every field came from and what depends on it, so an upstream change triggers an impact review instead of a surprise outage. A catalog such as Unity Catalog centralizes table registration, access grants, and lineage across workspaces. Tag sensitive columns, enforce row-level and column-level security at the catalog layer, and audit every access.
## Ownership
Every dataset needs a named owner responsible for its quality, documentation, and access decisions. Unowned data rots: nobody fixes the broken feed, nobody answers the analyst's question, and trust in the platform erodes. Ownership plus lineage plus automated quality checks is the minimum viable governance stack.
