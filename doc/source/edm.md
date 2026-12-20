# Entity Data Model (EDM)

The Entity Data Model is the data model of the Digital Twins kept by MuPIF DB: entities, their attributes (with types, shapes and units) and the links between them, defined by a schema for each use case. Simulation workflows read their inputs from entities and write their outputs into new entity states. The concept (states and processes, mapping of workflows to the twin, an example) is explained in the chapter *Digital twins and simulations* of the [MuPIF manual](https://mupif.readthedocs.io/en/master/user/digital-twin.html); this chapter is the reference: the schema, the format of values, the dot notation, the REST API and the Python client, and what the scheduler does with workflows mapped to the EDM.

The EDM is implemented in `mupifDB/api/main.py` (the endpoints under `/api/EDM/`); `mupifDB/api/edm/dms3.py` is a standalone copy of the same code (a FastAPI app without authentication, used by the tests in `mupifDB/api/edm/test_dms3.py` and the notebooks next to it).

## Databases, collections and the schema

Every EDM database is a separate MongoDB database (e.g. `dms0`), next to the `MuPIF` database of workflows and executions. It contains

- the collection `schema` with the schema (one document);
- one collection for every entity type of the schema, one document per entity;
- the GridFS collections (`fs.files`, `fs.chunks`) with stored files and very large entities.

A database is created by setting its schema (`POST /api/EDM/{db}/schema`, administrators only). The database of MuPIF DB itself (`MuPIF`) and the system databases of MongoDB (`admin`, `local`, `config`) cannot be EDM databases, and the EDM endpoints do not access databases without a schema. The schema maps each entity type to its attributes, each attribute described by:

| Key | Default | Meaning |
|---|---|---|
| `dtype` | `f` | type of a value: `f` float, `i` integer, `?` boolean, `str` string, `bytes` binary data, `object` any JSON data |
| `unit` | none | unit of a numeric value, a string understood by [astropy](https://docs.astropy.org/en/stable/units/) (`m`, `kN*m`, `kg/m3`, `um/m`, ...) |
| `shape` | `[]` | dimensions of an array value, at most 5; `[]` is a scalar, `[3]` a 3-vector, `[-1,3]` any number of 3-vectors (`-1`: any size) |
| `link` | none | the attribute links to an entity of this type (instead of holding a value) |
| `implicit` | `{}` | constant keys (string or integer values) added to the value when it is read, not stored, e.g. `{"DataID": "PID_Length", "ClassName": "ConstantProperty"}` |

The schema is validated when it is set:

- units must be known to astropy; links must point to types defined in the schema;
- a link is either one entity (`shape: []`) or a list of entities (`shape: [-1]`, or a fixed size), and has no `unit` and no `implicit` keys;
- `bytes` attributes have no shape (and `object` attributes should not have one);
- every type gets the attribute `meta` (`dtype: object`) automatically; it may not be defined in the schema.

An example, a shortened version of `mupifDB/api/edm/dms-schema.json` (a beam with a concrete cross section and their states), used in the examples below:

```json
{
  "Beam": {
    "cs":      { "link": "CrossSection" },
    "length":  { "unit": "m" },
    "height":  { "unit": "m" },
    "density": { "unit": "kg/m3" }
  },
  "CrossSection": {
    "rve":          { "link": "ConcreteRVE" },
    "rvePositions": { "shape": [-1, 3], "unit": "m" }
  },
  "ConcreteRVE": {
    "origin":    { "shape": [3], "unit": "m" },
    "size":      { "shape": [3], "unit": "um" },
    "materials": { "link": "MaterialRecord", "shape": [-1] }
  },
  "MaterialRecord": {
    "name":  { "dtype": "str" },
    "props": { "dtype": "object" }
  },
  "BeamState": {
    "beam":    { "link": "Beam" },
    "cs":      { "link": "CrossSection" },
    "npointz": { "dtype": "i" },
    "csState": { "link": "CrossSectionState", "shape": [-1] }
  },
  "CrossSectionState": {
    "rveStates":     { "link": "ConcreteRVEState", "shape": [-1] },
    "bendingMoment": { "unit": "kN*m" },
    "eps_axial":     { "unit": "um/m" }
  },
  "ConcreteRVEState": {
    "rve":      { "link": "ConcreteRVE" },
    "sigmaHom": { "unit": "MPa" }
  }
}
```

An existing schema is replaced only with `force=true`. The entities already stored are neither converted nor checked against the new schema; reading an entity with an attribute the schema no longer has fails. The API caches the schema of each database in its process: after replacing a schema, restart the API if it runs several worker processes.

Entity types may not be named `schema` or `blob` (their collections or URLs would collide with those of the schema and of the stored files), nor have names MongoDB cannot use for collections (with `$`, or starting with `system.`).

## Values

Values are sent and returned as JSON. On writing, they are validated against the schema; extra keys are ignored where noted.

| dtype | Written as | Stored and returned as |
|---|---|---|
| `f`, `i`, `?` with a unit | `{"value": 2500, "unit": "mm"}`; arrays as nested lists, `{"value": [[1,2,3],[4,5,6]], "unit": "mm"}` | `{"value": 2.5, "unit": "m"}`, converted to the unit of the schema |
| `f`, `i`, `?` without a unit | `{"value": 2}`, or bare: `2`, `[1, 2, 3]` | `{"value": 2}` |
| `str` | `{"value": "mat0"}`; arrays of strings as nested lists | `{"value": "mat0"}` |
| `bytes` | `{"value": "<text, e.g. base64>", "encoding": "base64"}` | the same |
| `object` | any JSON | the same |
| link | see *Creating entities* below | the linked entity, or its ID |

- The unit must be given if, and only if, the schema has one; it must be convertible to the unit of the schema. Returned units are written the way astropy writes them (`kN*m` is returned as `kN m`, `kg/m3` as `kg / m3`).
- The number of dimensions must match `shape`, and every dimension not given as `-1` must have the given size. Values are converted to the dtype of the schema (floats written to an `i` attribute are truncated).
- For quantities, only `value` and `unit` are stored: other keys (e.g. `ClassName`, `DataID`, `Time` of a MuPIF property) are dropped. Keys listed in `implicit` may be given, but must have the value of the schema; they are not stored and are added on reading.

Every entity carries `meta`, a dictionary of metadata. Entities read through the API have `meta.id` (their ID), `meta.type` and, when reached through a link, `meta.parent` (the ID of the entity linking to them). Further keys are set by users and by the scheduler: `execution` (the execution which created the entity), `epoch`, `orphaned`, `replacedByEpoch` (see *Workflows mapped to the EDM* below), `upstream` (the original of a clone), and any others, e.g. `tags`.

Files are stored separately (`POST /api/EDM/{db}/blob/upload`, returning the ID of the file) and referenced from an `object` attribute, e.g. `{"FileID": "<ID>"}`. An entity with more than about 6 MB of data (estimated; MongoDB documents are limited to 16 MB) is stored in GridFS automatically; it is read and written like any other entity, and found by `find` by its metadata only.

## Dot notation

A path in dot notation addresses data starting from an entity given by its type and ID. It is a sequence of attribute names separated by dots, each optionally followed by a subscript:

| Path element | Meaning | Example |
|---|---|---|
| `attr` | attribute; a link is followed to the linked entity | `beam.length` |
| `attr[i]` | item *i* of a list of links (negative counts from the end) | `csState[0]`, `csState[-1]` |
| `attr[i,j,...]` | several items, in this order (one item: `[i,]`) | `csState[1,0]` |
| `attr[a:b:c]` | slice, as in Python; any part may be omitted | `csState[:]`, `csState[::-1]`, `materials[1:]` |
| `attr[sel\|filter]` | the selected items for which *filter* is true | `csState[:\|eps_axial["value"]<800]` |

Rules:

- Subscripts are allowed only on links, and a list of links must be subscripted: `csState.bendingMoment` is an error, `csState[:].bendingMoment` is correct. A link to one entity takes no subscript. Value attributes cannot be indexed: an array is read and written whole.
- A path ends at an entity (the whole entity is addressed) or at a value attribute; nothing may follow a value attribute.
- A path without wildcards (multi-indices or slices) addresses one item, and the result is one value or entity. A path with wildcards addresses a list of items, in the order of the subscripts (nested wildcards multiply): the result is a list, even with one or no item. `csState[:].rveStates[:].rve.materials[:].name` on the example data gives 6 names (3 RVE states, each linking to an RVE with 2 materials).
- A filter is a Python expression, evaluated by [asteval](https://lmfit.github.io/asteval/) for each selected item. Its names are the attributes of the entity: values as stored (a quantity is a dictionary, `sigmaHom["value"]`, in the unit of the schema), links as entities whose attributes are accessed with a dot (`rveStates[0].sigmaHom["value"]`), and `meta` (`"tag1" in meta.tags`). Python built-ins such as `len`, `all`, `any` are available, e.g. `csState[:|len(rveStates)<2]` or `csState[:|all([r.sigmaHom["value"]>80 for r in rveStates])]`. The filter must give a boolean (or integer). With a filter, even a plain index gives a list (empty if the item is dropped).

The dot notation is used by `GET` and `PATCH` of entities, by `safe-links`, and in workflow metadata (`EDMPath`, prefixed by the name of a root entity).

## REST API

All endpoints are under `/api/EDM/` and need an authenticated user, like the rest of the API: log in with `POST /api/login` (form fields `username`, the e-mail, and `password`) and send the returned `access_token` as `Authorization: Bearer <token>` (the web interface uses the cookie set by the login). The interactive documentation of all endpoints is at `/api/docs` of the server and in [REST API](rest-api.rst).

| Endpoint | Purpose |
|---|---|
| `POST {db}/schema?force=&dry_run=` | set the schema (creates the database); administrators only. With `dry_run=true`: only validate it and return it as it would be stored (any user) |
| `GET {db}/schema` | the schema |
| `GET {db}/schema/graphviz` | the schema as a Graphviz (DOT) digraph |
| `GET {db}/schema/usage` | stored data per type: entities, large (GridFS) ones, entities per attribute, stored attributes not in the schema, collections without a type |
| `GET /api/EDM/` | the EDM databases (with a schema; not MuPIF DB's own nor MongoDB's system databases) |
| `GET {db}` | the entity types |
| `GET {db}/{type}?page=&pageSize=` | the entities of a type, paginated, with their metadata and the executions which created them |
| `PUT {db}/{type}/find` | IDs of the entities matching a MongoDB query (without server-side JavaScript: `$where`, `$function`, `$accumulator`) |
| `POST {db}/{type}` | create an entity with nested entities; returns its ID |
| `GET {db}/{type}/{id}?path=&max_level=&tracking=&meta=&shallow=` | read an entity, or data addressed by a path |
| `PATCH {db}/{type}/{id}` | set attributes addressed by a path |
| `GET {db}/{type}/{id}/graph?debug=` | the graph of entities reachable through links |
| `GET {db}/{type}/{id}/safe-links?paths=` | entities a clone can share, given the attributes to be modified |
| `GET {db}/{type}/{id}/clone?shallow=` | copy an entity with the entities it links to; returns the ID of the copy |
| `GET {edmDb}/{type}/{id}/executions_using_entity` | executions using the entity as an input root |
| `POST {db}/blob/upload`, `GET {db}/blob/{id}` | store and download a file |

The writing endpoints (`POST` of entities and files, `PATCH`, `clone`) accept the header `X-MupifDB-Lease`, sent by a workflow run by the scheduler: the write is refused with 409 if the lease of the execution is no longer current (the execution was taken over by another attempt). Requests without the header are not checked.

Requests whose body does not have the expected structure are refused with 422. An unknown database (one without a schema), entity type, entity or file is reported as 404; an invalid request (a path, a value or a filter not matching the schema, incompatible units, an invalid ID) as 400. The response gives the reason in `detail`.

The examples use Python with `requests`; any HTTP client works the same way:

```python
import requests

API = 'http://localhost:8005/api/'
token = requests.post(API + 'login', data={'username': 'user@example.com', 'password': '...'}).json()['access_token']
H = {'Authorization': f'Bearer {token}'}
DB = 'demo'

def get(path, **params):
    r = requests.get(API + path, params=params, headers=H)
    r.raise_for_status()
    return r.json()
```

### Creating entities

`POST {db}/{type}` creates an entity from a JSON document with its attributes; any attribute may be omitted (it is then not stored), unknown attributes are an error. A link is given as

- a dictionary: a new entity of the linked type, created from it (recursively);
- the ID of an existing entity, which is linked as it is;
- a relative path to an entity created earlier in the same request, so that one entity is linked from several places. The leading dots ascend from the entity holding the link, one level for each dot (dots beyond the top-level entity are ignored), the rest descends (plain indices allowed, e.g. `"..csState[0].rveStates[0].rve"`). The simplest form starts with as many dots as needed to reach the top-level entity and continues with the path from there, e.g. `"...beam.cs.rve"`; this is also how `tracking` writes them. The target must come earlier in the document.

A list of links is a list of these. `meta` may be given with any metadata.

```python
state = {                                   # BeamState
    "beam": {                               # Beam (new entity)
        "length":  {"value": 2500, "unit": "mm"},
        "height":  {"value": 20, "unit": "cm"},
        "density": {"value": 3.5, "unit": "g/cm3"},
        "cs": {                             # CrossSection
            "rvePositions": {"value": [[1, 2, 3], [4, 5, 6]], "unit": "mm"},
            "rve": {                        # ConcreteRVE
                "origin": {"value": [5, 5, 5], "unit": "mm"},
                "size":   {"value": [150, 161, 244], "unit": "um"},
                "materials": [              # list of MaterialRecord
                    {"name": {"value": "mat0"}, "props": {"origin": "CZ", "year": 2018}},
                    {"name": {"value": "mat1"}, "props": {"origin": "PL", "year": 2016}},
                ],
            },
        },
    },
    "cs": ".beam.cs",                       # the cross section created above
    "npointz": 2,
    "csState": [
        {"eps_axial": {"value": 344, "unit": "um/m"},
         "bendingMoment": {"value": 869, "unit": "kN*m"},
         "meta": {"tags": ["tagCommon", "tag1"]},
         "rveStates": [
             {"rve": "...beam.cs.rve", "sigmaHom": {"value": 89.5, "unit": "MPa"}},
             {"rve": "...beam.cs.rve", "sigmaHom": {"value": 81.4, "unit": "MPa"}},
         ]},
        {"eps_axial": {"value": 878, "unit": "um/m"},
         "bendingMoment": {"value": 123, "unit": "kN*m"},
         "meta": {"tags": ["tagCommon", "tag2"]},
         "rveStates": [
             {"rve": "...beam.cs.rve", "sigmaHom": {"value": 55.6, "unit": "MPa"}},
         ]},
    ],
}
ID = requests.post(API + f'EDM/{DB}/BeamState', json=state, headers=H).json()
```

### Reading

`GET {db}/{type}/{id}` returns the entity with all entities reachable from it, nested; with `path`, the data the path addresses:

```python
get(f'EDM/{DB}/BeamState/{ID}', path='beam.length')                  # {'value': 2.5, 'unit': 'm'}
get(f'EDM/{DB}/BeamState/{ID}', path='csState[0].bendingMoment')     # {'value': 869.0, 'unit': 'kN m'}
get(f'EDM/{DB}/BeamState/{ID}', path='csState[:].bendingMoment')     # list of 2 values
get(f'EDM/{DB}/BeamState/{ID}', path='csState[:|eps_axial["value"]<800]')   # list of 1 entity
get(f'EDM/{DB}/BeamState/{ID}', path='cs.rve.materials[0]')          # the entity, as a dictionary
```

Options for entities:

- `max_level`: follow links only to this depth; `0` returns the entity without its links; negative (the default): no limit.
- `tracking`: an entity met again is returned as the relative path to its first occurrence (e.g. `"cs": ".beam.cs"`) instead of being repeated; such a result can be posted back to create a copy.
- `meta`: include `meta` (default `true`).
- `shallow`: space-separated IDs of entities returned as their ID instead of expanded.

`GET {db}/{type}` lists the entities of a type one page at a time (`page` from 1, `pageSize`, default 20), with their metadata and, for entities created by a workflow, the execution (`executionId`) and its end date (`createdDate`). `PUT {db}/{type}/find` returns the IDs of entities matching a MongoDB query on the stored documents, in which a value attribute is a sub-document and a link the ID of the linked entity:

```python
requests.put(API + f'EDM/{DB}/MaterialRecord/find', json={'filter': {'name.value': 'mat0'}}, headers=H).json()
requests.put(API + f'EDM/{DB}/BeamState/find', json={'filter': {'meta.execution': '<execution ID>'}}, headers=H).json()
```

### Writing

`PATCH {db}/{type}/{id}` sets attributes addressed by a path, with `{"path": ..., "data": ...}`. The path must end with a value attribute or `meta`; links cannot be changed. For a path without wildcards, `data` is the value; for a path with wildcards, a list with one value for each addressed attribute, in order. `meta` is merged with the given dictionary.

```python
requests.patch(API + f'EDM/{DB}/BeamState/{ID}', json={'path': 'beam.length', 'data': {'value': 0.005, 'unit': 'km'}}, headers=H)
requests.patch(API + f'EDM/{DB}/BeamState/{ID}', json={'path': 'csState[0:2].bendingMoment',
               'data': [{'value': 55, 'unit': 'kN*m'}, {'value': 66, 'unit': 'kN*m'}]}, headers=H)
requests.patch(API + f'EDM/{DB}/BeamState/{ID}', json={'path': 'meta', 'data': {'tags': ['reviewed']}}, headers=H)
```

Entities cannot be deleted through the API.

### Cloning

A new state of an entity is made by cloning the old one and writing the new values into the clone. `GET {db}/{type}/{id}/clone` copies the entity with all entities reachable from it, except those given in `shallow`, which the clone links to instead (an entity linked several times is copied once). Each copied entity has `meta.upstream`, the ID of its original.

To copy only what will change, ask `safe-links` first, with the paths of the attributes which will be written: it returns the entities which are not on the way from the cloned entity to any of these attributes, so they can be shared:

```python
mods = ['csState[0].bendingMoment', 'csState[1].bendingMoment']
safe = get(f'EDM/{DB}/BeamState/{ID}/safe-links', paths=' '.join(mods))
ID2 = get(f'EDM/{DB}/BeamState/{ID}/clone', shallow=' '.join(safe))
# the new BeamState and its two CrossSectionStates are copies; the beam, its cross section,
# the RVE with its materials and the RVE states are shared with the original
```

This is what the scheduler does for output roots with `createFrom` (see below).

### Schema and graph

`GET {db}/schema/graphviz` returns the schema as DOT source (a JSON string), e.g. to be rendered with `dot -Tsvg`: a record node for each entity type, listing its attributes as `name: dtype[shape] (unit)` and its links as `name[shape] → Type`, and an edge for each link (with a crow's foot for lists of links); `meta`, present in every type, is left out. `GET {db}/{type}/{id}/graph` returns `[nodes, edges]`, the IDs of the entities reachable from the entity and the `[from, to]` pairs of IDs for the links between them (with `debug=true`, each node is the type and the ID separated by a newline). The browser tools of [DT Explorer](https://github.com/mupif/DTExplorer) (Digital Twin Explorer, formerly EDM Visualizer) show these graphs interactively, together with the executions which created the entities and used them: the Explorer (and its predecessor, the interactive browser) expands the graph of an entity step by step, in the style of the EDM Editor, and the static visualizer draws the context of an entity for embedding in other pages.

MuPIF DB serves them next to the API:

- `/dt_explorer/` serves the Explorer: the files of the directory `DT_EXPLORER_PATH` (environment variable, default `/var/lib/mupif/DTExplorer/Explorer`; the `Explorer/` directory of the DTExplorer repository). The page signs in to the API of the same server. Links can choose the entity, e.g. `/dt_explorer/?db=dms0&type=BeamState&id=…&depth=1`. Without that directory, `/dt_explorer/` answers 404.
- `/edm_visualizer/` serves a single page, `index.html` of the directory `EDM_VISUALIZER_PATH` (default `/var/lib/mupif/EDMVisualizer/dist`), e.g. the former interactive browser.

The [EDM Editor](https://github.com/mupif/EDMEditor) edits schemas graphically (entity types, attributes, links), from
files or from a database through this API: it lists the databases (`GET /api/EDM/`), validates a schema with
`dry_run` before saving it, and shows the stored entities each change affects (`schema/usage`); its read-only data
inspection lists, opens and queries stored entities.

## Python client

`mupifDB.api.client` (with the server and account of the other client functions, `MUPIFDB_REST_SERVER` and `API_CREDENTIALS_FILE`) contains:

| Function | Endpoint |
|---|---|
| `getEDMData(DBName, Type, ID, path)` | `GET {db}/{type}/{id}?path=` |
| `setEDMData(DBName, Type, ID, path, data)` | `PATCH {db}/{type}/{id}` |
| `createEDMData(DBName, Type, data)` | `POST {db}/{type}` |
| `cloneEDMData(DBName, Type, ID, shallow=[])` | `GET {db}/{type}/{id}/clone` |
| `getSafeLinks(DBName, Type, ID, paths=[])` | `GET {db}/{type}/{id}/safe-links` |
| `getEDMEntityIDs(DBName, Type, filter=None)` | `PUT {db}/{type}/find` |
| `getEDMDataArray(DBName, Type, page=1, pageSize=20)` | `GET {db}/{type}`, one page |
| `uploadEDMBinaryFile(DBName, binary_data)`, `getEDMBinaryFileByID(DBName, fid)` | `blob/upload`, `blob/{id}` |


## Workflows mapped to the EDM

A workflow declares in its metadata the root entities it works with (`EDMMapping`) and, for each input and output, the path of its value (`EDMPath`, `<root name>.<path>`). An example and the concept are in the MuPIF manual; the details:

Each root of `EDMMapping` has a `Name` (used in `EDMPath`), `EDMEntity` (the entity type) and `DBName` (the EDM database), and optionally:

- `createFrom: <name>`: an output root, created by cloning the root of that name;
- `createNew: {...}`: an output root, created as a new entity from the given attributes (as for `POST {db}/{type}`; `{}` creates an empty entity);
- `EDMList: true`: the root is a list of entities (`ids`) instead of one (`id`); the inputs and outputs mapped to it are `mupif.DataList`s, one item for each entity. An output root with `EDMList` gets one entity (cloned or new) for each item of the first `DataList` output mapped to it.

Roots without `createFrom` and `createNew` are input roots: the user chooses their entities for each execution, in the web interface or with `PATCH /api/executions/{uid}/set_onto_base_object_id` (`{"name": <root name>, "value": <entity ID>}`) or `set_onto_base_object_ids` (`"value": [<IDs>]`, for `EDMList` roots). An execution created with `no_edm` has no roots, and its inputs are set directly.

`EDMPath` is the path of the value from its root, e.g. `BS_in.beam.cs.rve.size`. Inputs without `EDMPath` are set in the execution record, outputs without it are stored there.

When the execution runs:

1. The compulsory inputs are checked: an input mapped to the EDM must have a value there (`value`, or `FileID` for files); otherwise the execution fails without starting.
2. The workflow process (`mupifDB/workflowmanager.py`) reads every input from its path and sets it into the workflow, converted to the MuPIF type of the input (table below).
3. It runs the workflow.
4. It creates the output roots: a `createFrom` root is cloned from the (input) root it names, sharing all entities not on the way to the paths of the outputs mapped to it (`safe-links`); a `createNew` root is created. The IDs are stored in the execution record (`EDMMapping[].id` or `ids`), and each new root gets `meta.execution` (the execution ID) and, when run by the scheduler, `meta.epoch` (the epoch of the lease of the attempt). If an earlier attempt of the same execution had created roots already, the new attempt creates fresh ones and marks the earlier ones `meta.orphaned: true` (with `replacedByEpoch`): an attempt cut off from the database may still be writing into its roots.
5. It writes every output to its path.

Outputs mapped to an input root (one without `createFrom`/`createNew`) are written into the entity the user chose, which is modified in place: map outputs to created roots to keep the history of states.

The MuPIF types and how they are stored (the dtype of the attribute in the schema must fit):

| Input/output type | Input: read from the attribute | Output: written to the attribute | dtype |
|---|---|---|---|
| `mupif.Property`, `ValueType` `Scalar`, `Vector`, `Tensor` | a constant property with the value of the attribute converted to the `Units` of the input (an empty `Units`: the unit of the schema is kept); a unit of another dimension fails the execution before the workflow starts | `value` and `unit`, converted to the unit of the schema | `f` (with `unit` and `shape`) |
| `mupif.Property`, `ValueType` `ScalarArray`, `VectorArray`, `TensorArray` | not supported | the property saved as HDF5 in the files of the EDM database; the attribute is set to `{"ClassName", "FileID", "ValueType", "DataID"}` | `object` |
| `mupif.String` | `value` | `value` | `str` |
| `mupif.TemporalProperty` | the whole dictionary | `{"ClassName", "DataID", "ValueType", "value", "unit", "Times"}` | `object` |
| `mupif.PyroFile` | `{"FileID": ...}`, a file of the MuPIF DB file storage, downloaded and passed as a `PyroFile` | the file uploaded to the MuPIF DB file storage, `{"FileID": ...}` | `object` |
| `mupif.DataList[...]` (`EDMList` roots) | items of type `Property`, `String` or `TemporalProperty`, one from each entity of `ids` | item *i* written to entity *i* of `ids` (the numbers must agree) | of the item |
| `mupif.Field`, `TemporalField`, `HeavyStruct` | — | not mapped to the EDM: stored in the execution record | — |

Related endpoints of executions: `GET /api/executions/{uid}/inputs_with_edm` and `outputs_with_edm` return the inputs (outputs) of an execution with the values read from the EDM (properties and strings) and the root entity of each; `GET /api/EDM/{edmDb}/{type}/{id}/executions_using_entity` the executions which used an entity as an input root, newest first.

## Known limitations

The EDM API is tested by `mupifDB/api/test_edm_api.py` (on a throwaway MongoDB), the creation of output roots by `mupifDB/test_edm_attempts.py`, and a workflow mapped to the EDM end to end, through the scheduler, by `test_05_edm_workflow` in `mupifDB/test_scheduler.py` (workflow `workflows/edm01.py`).

- **Large entities** (stored in GridFS) are found by `find` only by their metadata, not by their attributes.
- **Permissions**: every authenticated user can read and write the data of every EDM database; only setting a schema needs administrator rights.
