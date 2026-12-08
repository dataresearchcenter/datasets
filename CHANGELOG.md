# Changelog

## 2026.12.6 (2026-12-08)

## 2026.12.5 (2026-12-07)

## 2026.12.4 (2026-12-07)

### Fix

- **builders**: update ocds template
- **datasets**: update maintainer

## 2026.12.3 (2026-12-07)

## 2026.12.2 (2026-12-03)

### Fix

- use correct data store uri

## 2026.12.1 (2026-12-03)

### Fix

- **docker**: install make and check it

## 2026.12.0 (2026-12-02)

### BREAKING CHANGE

- **de_abgeordnetenwatch**: integrate into investigraph
- **de_lobbyregister**: migrate to investigraph

### Feat

- **eu_ted**: apply new eform parsing
- **eu**: improve cordis and fts, add fts 2025
- **workflows/weekly**: extract worldbank datasets
- **workflows/daily**: re-add slower datasets
- make memorious fetch inside investigraph incremental
- **eu_ted**: 32 shards
- **eu_rrf**: add top 100 recipients dataset
- **landmatrix**: scrape source documents, deal details
- **ec_meetings**: use investigrapg fetch helper
- **de_lobbypedia_parteispenden**: upgrade, improve api calls
- **gdho**: cleanup
- **de_lobbyregister**: crawl document sources
- **ec_meetings**: rewrite to match new source + include meeting minutes
- **de_bundestag_dip**: update api key
- **memorious**: Add NARA NSDAP Membership Records
- Add eu_ted daily notices incremental
- Add memorious eu_ec_ease scraper
- Add de_bnetza_mastr dataset
- Add OCDS datasets
- Add worldbank scrapers & catalog
- Fix and add de_lobbyregister to daily scraper
- Add landmatrix.org scraper
- EU CORDIS research funding datasets
- eu_farmsubsidies with recent years scopes
- **usrtk**: Add scraper for usrtk.org website documents
- **de_sehrgutachten**: Ausarbeitungen der Wissenschaftlichen Dienste
- Add de gov scrapers
- de_bt_ua
- eu_ceo_crispr
- de_fds_military_industry_meetings
- de_bt_va
- de_fds_klimastiftung
- de_fds_collections
- bishop_accountability scraper
- de_parlamentsspiegel
- amnesty_research_reports
- de_bundestag_dip
- Add transparency int knowledgehub scraper
- Add fragdenstaat foi documents scraper
- Add cli entrypoint
- Add corporateeurope.org scraper
- Add asktheeu.org scraper
- **utils**: Use common init function for proxy setting
- **de_bgh**: Add pagination
- corporate_prosecution_registry
- okfn_publicbodies
- gdho
- Add de_abgeordnetenwatch_full and keep original api ids
- map business categories from gnd standard vocab
- add birthplace and place of business
- include professions by via GND sru
- add family relations
- add additional properties to persons
- cleanup extract id function
- add membership to legal entities
- add sourceUrl
- cleanup transform code
- process country codes
- add gndId and references to viaf and isni
- add typing
- fix date format / add corporate legal form
- add wikidata to mapping
- add gnd transformation
- add parteispenden to Dockerfile
- get data from uri
- add lobbypedia parteispenden config
- de_gnd
- add de_abgeordnetenwatch_lobbymeetings
- make party
- add patterns for directorship
- fetch all entities
- export as ftm json
- make sidejob organization
- add dataset abgeordnetenwatch.de
- fr_hatvp extract stage
- **page**: add horizon / fp7 datasets
- **catalog**: add horizon / fp7 datasets
- **datasets**: add some OpenSanctions data

### Fix

- **landmatrix**: move choices to common module
- **de_fds_collections**: add missing operations.py
- **cordis**: clean malformatted csv cells better
- **bundestag**: rate limit and load balance runs
- **landmatrix**: emit file entities
- **ec_meetings**: emit file entities
- **de_lobbyregister**: emit file entities, pdf mimetype guard
- **make**: adapt new memorious cli
- **de_lobbyregister**: strip long filenames
- **de_lobbyregister**: circumvent acknowledgement
- **docker**: re-install more
- **docker**: jeez
- **docker**: upsi
- **docker**: ensure latest investigraph
- **workflows**: rename weekly-worldbank
- **ec_meetings**: better split org names
- **build**: resolve env var fight
- **de_lobbyregister**: remove resource
- **make**: drop outdated option
- **de_bgh**: tweak changed table column xpaths
- **de_sehrgutachten**: doc url extraction
- **de_sehrgutachten**: apply changed html structure
- **de_fragdenstaat**: handle missing title
- **eu_transparency_register**: use calamine excel reader
- **de_parlamentsspiegel**: More fixes
- **de_parlamentsspiegel**: Fix date format & Sachsen
- **eu_stateaid**: Fix invalid name
- Fix catalog build including aleph_url
- **ocds**: Ensure correct identifiers
- Fix investigraph.eu catalog build
- Fix worldbank datasets
- **ec_meetings**: Fix different column names
- wow, bundestag
- **de_parlamentsspiegel**: Fix reference_id regex
- **de_bundestag_dip**: Collapse spaces in document title
- **de_parlamentsspiegel**: Fix pagination and ensure reference_id
- **de_parlamentsspiegel**: Store with customized function
- **de_parlamentsspiegel**: Use correct emit cached function
- **de_bgh**: Fix date iteration and add more metadata
- **de_lobbyregister**: Repair and add new data for new version
- **de_gnd**: emit membership edge proxy
- add make_organization
- mapping
- **de_lobbypedia_parteispenden**: tweak proxy ids
- **datasets**: fix resource urls
- **de_abgeordnetenwatch_sidejobs**: fix extract_year
- **de_lobbyregister**: fix resource url
- prevent api bad gateway 502
- set unique ids
- workaround api limitations
- deal with missing organization and address
- correct path for context init
- **eu_transparency_register**: Repair
- **ec_meetings**: Repair
- **eu_transparency_register**: Repair changed column headers and stuff
- typos/naming
- typos/naming
- docker base image

### Refactor

- Tweak seed stage for gb_ccod, gb_ocod, Fix gb_pricepaid make_entity
- Refactor catalog building

### Perf

- **eu_ted**: Switch to monthly for previous years
- Emit based on incremental caching
- **utils**: Emit cached
- **de_abgeordnetenwatch_sidejobs**: Increase CHUNK_SIZE
- **de_abgeordnetenwatch_full**: Rewrite extract stage
- **de_gnd**: sort out unused records already during extract stage
- **de_lobbypedia_parteispenden**: simplify records generator
- **build**: try to speed things up a bit
