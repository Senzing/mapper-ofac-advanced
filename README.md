<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/senzing-logo-dark-theme.png">
    <img src="assets/senzing-logo-light-theme.png" alt="Senzing" width="240">
  </picture>
</p>

<h1 align="center">mapper-ofac-advanced</h1>

<p align="center"><b>Map the OFAC Advanced sanctions XML to JSON records for entity resolution</b></p>

<img src="assets/ember-rule.svg" alt="" width="100%" height="4">

## Overview

This mapper converts the U.S. Treasury Office of Foreign Assets Control (OFAC) Advanced sanctions feed
(`sdn_advanced.xml`) into JSON Lines that the SENZING® SDK loads: one record per sanctioned party (person,
organization, vessel or aircraft), with names, dates, nationality, addresses, identifiers, relationships and
sanctions metadata. It needs only the Python standard library and uses `lxml` for faster parsing when it is
installed.

The mapping tables live in `src/config/`:

- `src/config/feature_mappings.py` maps OFAC feature types to Senzing Entity Specification attributes.
- `src/config/id_doc_mappings.py` maps OFAC identity-document types to identifier features and types.

Lookups that ship inside the feed (countries, relationship types, sanctions programs) are read from the XML
itself, so the output follows the reference values of the file being mapped.

## Requirements

- Python 3.11 or newer.
- Optional: `lxml` for faster XML parsing (`python -m pip install lxml`). Without it the mapper falls back to
  the standard-library parser.

## Usage

1. Download the OFAC Advanced XML (`sdn_advanced.xml`) from the Treasury Sanctions List Service.
2. Run the mapper:

   ```bash
   python src/ofac_advanced_mapper.py sdn_advanced.xml --output-jsonl ofac_advanced.jsonl
   ```

   It writes one JSON object per line (default output file: `ofac_strict.jsonl`) and logs record, feature,
   relationship and identifier counts when it finishes. Every record has `DATA_SOURCE` `OFAC_ADVANCED`.

3. Update the Senzing configuration before the first load (next section), then load the file.

## Senzing configuration

The mapper emits features that are not in the default Senzing configuration. Apply the configuration updates
before loading, or those attributes are ignored at load:

```bash
sz_configtool -f src/ofac_config_updates.gtc
```

`src/ofac_config_updates.gtc` registers:

| Attribute | What it holds |
| --- | --- |
| `OFAC_ID` | the SDN party uid, on every record (also its `RECORD_ID`), compared exactly |
| `IMO_NUMBER` | vessel IMO number (Vessel Registration Identification) |
| `MMSI_NUMBER` | Maritime Mobile Service Identity |
| `CALL_SIGN` | vessel call sign |
| `ISIN_NUMBER` | ISIN |
| `NATIONAL_ID_SUBTYPE` | the registry under a broad `NATIONAL_ID_TYPE`: `OGRNIP` and `USCC` under `REGISTRATION_NUMBER` |

The file was verified with `sz_configtool` against the Senzing SDK 4.4.3 default configuration. The mapper also
emits `TAX_ID_TYPE`, which the Senzing SDK 4.4 default configuration already has. For an engine whose
configuration predates it, also apply `src/ofac_config_updates_tax_id_type.gtc`; do not apply that file to a
configuration that already has `TAX_ID_TYPE`, because `sz_configtool` then does not save.

## Output

A person record, abbreviated:

```json
{
  "DATA_SOURCE": "OFAC_ADVANCED",
  "RECORD_ID": "1001",
  "FEATURES": [
    {"RECORD_TYPE": "PERSON"},
    {"OFAC_ID": "1001"},
    {"NAME_FULL": "PERSONA EXEMPLAR", "NAME_TYPE": "PRIMARY"},
    {"DATE_OF_BIRTH": "1948-12-10"},
    {"NATIONALITY": "Egypt"},
    {"PASSPORT_NUMBER": "P123", "PASSPORT_COUNTRY": "EG"},
    {"REL_ANCHOR_DOMAIN": "OFAC_ADVANCED", "REL_ANCHOR_KEY": "1001"},
    {"REL_POINTER_DOMAIN": "OFAC_ADVANCED", "REL_POINTER_KEY": "2001", "REL_POINTER_ROLE": "CONTROLLED_BY"}
  ],
  "SANCTIONS_LIST": "SDN",
  "SANCTIONS_PROGRAMS": "SDGT",
  "SANCTIONS_DATE": "2020-01-02"
}
```

An organization record, abbreviated:

```json
{
  "DATA_SOURCE": "OFAC_ADVANCED",
  "RECORD_ID": "5001",
  "FEATURES": [
    {"RECORD_TYPE": "ORGANIZATION"},
    {"OFAC_ID": "5001"},
    {"NAME_ORG": "SAMPLE TRADING LTD", "NAME_TYPE": "PRIMARY"},
    {"TAX_ID_TYPE": "EIN", "TAX_ID_NUMBER": "00-0000001", "TAX_ID_COUNTRY": "US"},
    {"NATIONAL_ID_TYPE": "REGISTRATION_NUMBER", "NATIONAL_ID_SUBTYPE": "USCC",
     "NATIONAL_ID_NUMBER": "91000000TEST00001X", "NATIONAL_ID_COUNTRY": "CN"}
  ]
}
```

- **Names.** A person's name is `NAME_FULL` (the documented name parts joined); an organization, vessel or
  aircraft name is `NAME_ORG`; a party of unknown type gets `NAME_FULL`. Names are not parsed into
  `NAME_FIRST` / `NAME_LAST`, because the feed's name parts carry no reliable type. `NAME_TYPE` is
  `PRIMARY`, `AKA`, `FKA` or `NKA` from the alias type.
- **Dates.** `DATE_OF_BIRTH`, `REGISTRATION_DATE` and the other dates are emitted at the precision the feed
  states: `YYYY-MM-DD`, `YYYY-MM` or `YYYY`. A period that spans several years ("1955 to 1957") emits each
  year as its own date feature. A span longer than 20 years (`MAX_DATE_SPAN_YEARS`) is treated as malformed:
  only its two bound years are emitted and a warning is logged.
- **Nationality and citizenship.** `NATIONALITY` and `CITIZENSHIP` take the text of the referenced location.
- **Relationships.** Each record anchors itself (`REL_ANCHOR_*`) and points at related parties
  (`REL_POINTER_*`) with a role such as `CONTROLLED_BY` or `OWNS_CONTROLS`; former relationships get a
  `FORMER_` prefix.
- **Payload.** Values that do not identify a party (sanctions list and programs, vessel flag, title,
  Chinese Commercial Code, Government Gazette Number and others) are top-level attributes, not features.
  When a party has several distinct values for one attribute, they are joined with `"; "` in document order.

## Identifier typing

Identifier types follow the Senzing identifier crosswalk vocabulary, so the same identifier from different
sources lands in the same feature and type and can resolve:

- A source identifier with an explicit label maps as labelled (a mislabelled value is a defect in the source,
  not something the mapper corrects).
- Type values are the canonical upper-case tokens: `REGISTRATION_NUMBER`, `VAT`, `EIN`, `NIT`, `INN`,
  `CUIT`, `CURP`, `DNI`, `CEDULA` and so on.
- A generic label that names no specific scheme ("National ID No.", "Tax ID No.") leaves the `*_TYPE`
  blank; the feature already states the class.
- Business registrations are `NATIONAL_ID_TYPE=REGISTRATION_NUMBER`. A specific registry is named with
  `NATIONAL_ID_SUBTYPE`: `OGRNIP` (Russia) and `USCC` (the Unified Social Credit Code of China).
- Tax identifiers are `TAX_ID`: US FEIN is `TAX_ID_TYPE=EIN` (country `US`), NIT is `TAX_ID_TYPE=NIT`,
  VAT is `TAX_ID_TYPE=VAT`, CUIT is `TAX_ID_TYPE=CUIT` (country `AR`) and a Russian-issued "Tax ID No." is
  `TAX_ID_TYPE=INN`.
- Passports, SSNs, driver's licenses and LEIs use their dedicated features. Licenses, permits, voter and
  other many-per-party documents use `OTHER_ID` with a canonical token (`LICENSE`, `PERMIT`, `ELECTORAL`, ...).

`docs/id-type-normalization.md` explains the rules and ends with the full per-document-type table, generated
from `src/config/id_doc_mappings.py`. Regenerate it after changing the mapping:

```bash
python tests/test_docs_id_table.py
```

## Development

Install the test and lint tools from the dependency groups in `pyproject.toml` (pip 25.1 or newer):

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --group test --group lint
```

- Tests: `python -m pytest`; with coverage, `coverage run --source=src -m pytest && coverage report
  --fail-under=80`.
- Lint: `pylint $(git ls-files '*.py')` and `black --check .` (120-character lines).

Pull requests run pylint, pytest (with and without `lxml`), a spellcheck, workflow linting and a `pip-audit`
scan of every dependency group.

## Contributing

Bug reports and pull requests are welcome; see `CONTRIBUTING.md`. When a change alters the emitted JSON,
update `CHANGELOG.md` and, for identifier changes, regenerate the table in `docs/id-type-normalization.md`.
