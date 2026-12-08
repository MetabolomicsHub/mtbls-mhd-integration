## v1.0.5 (2026-12-08)

### Fix

- failure if there is no name or value for CvTermObject

## v1.0.4 (2026-11-05)

### Fix

- ontology lookup service integration error

## v1.0.3 (2026-11-03)

### Fix

- mhd model update

## v1.0.2 (2026-11-02)

### Fix

- mhd model dependency update
- lookup match error for single column values

## v1.0.1 (2026-10-28)

### Fix

- announcement file creation update

## v1.0.0 (2026-10-28)

### BREAKING CHANGE

- MHD model v0.1 support is deprecated.
- v1.0 update

### Fix

- builder updates to create valid sdrf files
- convertor is not aligned with the updated mhd-model
- funder length limit check

### Refactor

- **MHD-convertor-for-v1.0**: mhd model v1.0 support is implemented

## v0.0.52 (2026-10-06)

### Fix

- cv term search error if there is no source or accession

## v0.0.51 (2026-09-23)

### Fix

- mtbls raw file exceptions are extended

## v0.0.50 (2026-09-23)

### Fix

- mzml files will be converted as mhd raw files

## v0.0.49 (2026-09-15)

### Fix

- Merge branch 'main' of https://github.com/MetabolomicsHub/mtbls-mhd-integration

## v0.0.48 (2026-09-11)

### Fix

- keycloak auth user profile update

## v0.0.47 (2026-09-10)

### Fix

- refmet id ontology term update

## v0.0.46 (2026-09-09)

### Fix

- mhd cenversion errors
- updates for mhd-model v1.0
- value creation error

## v0.0.45 (2026-06-08)

### Fix

- cv term creation error
- node creation with cache

## v0.0.44 (2026-06-05)

### Fix

- relative path check error
- resolve relative path

## v0.0.43 (2026-06-01)

### Fix

- use default cv terms if its name matches

## v0.0.42 (2026-06-01)

### Fix

- if ols failes, default cv terms' accession numbers are removed

## v0.0.41 (2026-05-30)

### Fix

- cv node key from accession and name

## v0.0.40 (2026-05-21)

### Fix

- dependency update

## v0.0.39 (2026-05-21)

### Fix

- cv term validation check error

## v0.0.38 (2026-05-20)

### Fix

- mhd convertor for multiple cv terms in a column

## v0.0.37 (2026-05-18)

### Fix

- find-cv-term error
- cv-term check update

## v0.0.36 (2026-04-28)

### Fix

- dependency updates

## v0.0.35 (2026-04-23)

### Fix

- cv term check error

## v0.0.34 (2026-04-15)

### Fix

- file format updates

## v0.0.33 (2026-04-11)

### Fix

- cicd pipeline update
- mhd model and dependency updates

## v0.0.32 (2026-04-10)

### Fix

- organization creation cause errors if name is less than 2 characters

## v0.0.31 (2026-04-08)

### Fix

- instrument class mapping updates

## v0.0.30 (2026-04-07)

### Fix

- lookup table error

## v0.0.29 (2026-04-07)

### Fix

- scan polarity convertion updates

## v0.0.28 (2026-04-02)

### Fix

- ms mhd enabled convertor error

## v0.0.27 (2026-04-02)

### Fix

- mhd model and mtbls conversion updates

## v0.0.26 (2026-03-26)

### Fix

- mtbls conversion errors for legacy studies

## v0.0.25 (2026-03-25)

### Fix

- mhd_model_version default value error

## v0.0.24 (2026-03-25)

### Fix

- mtbls-conversion error

## v0.0.23 (2026-03-23)

### Fix

- mtbls mhd files can created on local

## v0.0.22 (2026-03-20)

### Fix

- model validation using mhd-model library

## v0.0.21 (2026-03-19)

### Fix

- announcement file validation
- extension error
- include csv files in package
- find file format error

### Refactor

- mtbls mapping file parse improvement

## v0.0.20 (2026-02-08)

### Fix

- mhd-model update

## v0.0.19 (2026-02-08)

### Fix

- mhd convertor updates for initial ms-profile

## v0.0.18 (2026-02-06)

### Fix

- grant identifier conversion update

## v0.0.17 (2026-02-06)

### Fix

- measurement conversion error

## v0.0.16 (2026-02-05)

### Fix

- missing contact email and affiliation list convertion

## v0.0.15 (2026-02-05)

### Fix

- missin funder and grant values

## v0.0.14 (2026-02-03)

### Fix

- default MS profile convertor
- assay build error

## v0.0.13 (2026-02-02)

### Fix

- submission and public release date conversion error

## v0.0.12 (2026-01-29)

### Fix

- update metabolite identifier

## v0.0.11 (2026-01-28)

### Fix

- dataset license and public release date errors

## v0.0.10 (2026-01-28)

### Fix

- public release date and submission date conversion error

## v0.0.9 (2026-01-28)

### Fix

- public release date and submission date conversion error

## v0.0.8 (2026-01-27)

### Fix

- public release date and submission date conversion error

## v0.0.7 (2026-01-27)

### Fix

- public release date and submission date conversion error

## v0.0.6 (2026-01-24)

### Fix

- dependency updates

## v0.0.5 (2026-01-24)

### Fix

- db dependency update

## v0.0.4 (2026-01-23)

### Fix

- db_metadata updates

## v0.0.3 (2026-01-23)

### Fix

- dependency updates

## v0.0.2 (2026-01-23)

### Fix

- cicd pipeline updates and dependency upgrades
- remove sqlachemy deprecated method
- mhd model validation errors
- run convertor with custom configuration
- update dependencies
- model update and commandline definition
- updates after new fix release of mhd-model
- test data file is moved to another folder

### Refactor

- pre-commit and uv package manager integration
