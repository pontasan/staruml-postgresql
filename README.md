# PostgreSQL DDL and TypeScript for StarUML 8

> [!WARNING]
> **End of Maintenance — Please Migrate to [mermaid-forge](https://github.com/pontasan/mermaid-forge)**
>
> **This repository is no longer maintained.** Starting with StarUML v8, extensions are no longer permitted to read or write local files, ending support for extension-based file I/O workflows.
>
> We strongly recommend migrating to **[mermaid-forge](https://github.com/pontasan/mermaid-forge)** ([npm](https://www.npmjs.com/package/mermaid-forge)), which automatically converts existing StarUML (`.mdj`) project files into Mermaid (`.mmd`) ER diagrams and generates fully compatible SQL DDL (along with PDF/SVG diagrams) directly from Mermaid notation:
>
> ```sh
> npm install -g mermaid-forge
> mermaid-forge import model.mdj -o model.mmd
> mermaid-forge ddl model.mmd -o data_model_ddl.sql
> ```

Generate PostgreSQL DDL from ERD models. Entities owned directly by a data model also produce TypeScript entities, value objects, converters and DAOs.

## Install

Extract the entire extension folder under the [StarUML user extensions directory](https://docs.staruml.io/developing-extensions/getting-started/). On macOS the resulting entry point should be `~/Library/Application Support/StarUML/extensions/user/staruml-postgresql/main.js`. Move any previous copy of this extension outside that directory before installing. Restart StarUML 8. The ZIP includes a ready-to-run `main.js`.

## Export Controller DDL with the StarUML CLI

Starting with StarUML 8, the [extension API](https://docs.staruml.io/developing-extensions/scripting-api/#limitations) does not allow extensions to read or write files directly. **Tools → PostgreSQL DDL → Preview SQL...** can display the SQL but cannot save it.

In this workflow, the AI agent saves the MDJ, then runs the [StarUML CLI](https://docs.staruml.io/user-guide/cli-command-line-interface/#ejs) with the bundled `controller-ddl.ejs` template. The CLI writes a temporary `.sql` file. The agent verifies the SQL and reviews the diff before replacing the target file.

The export preserves the Controller header, statement order and formatting in UTF-8. The timestamp uses local time. No Node.js process or background service is required.

Run this macOS example from the installed extension folder. It writes a fresh file in a temporary directory.

```sh
out=$(mktemp -d)
"/Applications/StarUML.app/Contents/MacOS/StarUML" ejs "$PWD/samples/shop.mdj" \
  -t "$PWD/controller-ddl.ejs" -o "$out/shop_ddl.sql"
test -s "$out/shop_ddl.sql" && head -n 3 "$out/shop_ddl.sql"
```

For a project, use the absolute path to the saved MDJ. Name the output after the data model in lowercase with spaces replaced by underscores, followed by `_ddl.sql`. For example, `Data Model` becomes `data_model_ddl.sql`. Use a fresh temporary directory beside the MDJ. Check the log for errors, verify exactly one new file, inspect the SQL and diff, then replace only the intended DDL. The CLI can exit with status zero even if it produces no output.

The default selection requires a single data model with directly owned entities. For multiple models, use a unique selection such as `-s '@ERDDataModel[name=Order History]'` and a separate output file. Confirm exactly one match before using a fixed output path. A diagram's own tables require the separate diagram export.

To preview the Controller format, enable **Use StarUML Controller format for SQL-only exports** in **Tools → PostgreSQL DDL → Configure...**. This also controls the optional Node.js helper's `--sql-only` mode. The standalone template always uses the Controller format.

## Controller command

To request this format regardless of preferences, use the dedicated command in the Script Console.

```js
app.commands.execute('psqlddl:controller-sql', { dataModelId: model._id })
```

Here `model` is the target ERDDataModel. Omit the options to export all eligible models. For separate scripts, pass `part: 'create'` or `part: 'drop'` to get `<model>_table_create.sql` or `<model>_table_drop.sql`. The returned object maps filenames to SQL text. Duplicate output names cause an error.

The format follows [StarUML Controller](https://github.com/pontasan/staruml-controller/blob/1220856/ddl-generator.js), including schema qualification, reverse table drops, column types, individual unique constraints, FK indexes and trailing comments. The header preserves the Controller label and uses local time in YYYY/M/D H:mm:ss format. Only entities owned directly by a data model participate. Diagram-owned entities require the standard PostgreSQL export.

## Compatibility with 2.0.4g

The default **Match 2.0.4g output** setting reproduces the old files, including defects. Review them before deployment. The old defaults emit `undefined` in database locale clauses. Multiple diagrams can repeat foreign keys. Collection converters use the parent key. **For keyless tables the old DAO can update or delete every row.** Never run unchecked generated SQL or DAOs.

Clear **Match 2.0.4g output** in Preferences for corrected output. The same option is available as `{legacyOutput: false}` in the export command. This creates sequences before tables and drops them after tables in each script, fixes the locale, scopes references per diagram, uses the referenced collection key and omits unsafe keyless row operations. TypeScript guidance below describes this corrected mode.

To compare your own model, put one previous export in a dedicated folder. Run `node export.js project.mdj old-output --verify` with the same generation preferences. This read-only comparison checks relative filenames and every byte, including hidden files. Any difference exits with an error. The test hashes in `test/legacy-sha256.json` were collected with the unmodified extension at commit `7a44dd38eec53d6c3a5a0a29557d87255662032b` on StarUML 7.0.0.

## Optional Node.js helper for multi-file exports

The local helper uses the [StarUML CLI](https://docs.staruml.io/user-guide/cli-command-line-interface/#ejs) and the installed extension. On macOS the helper looks for `StarUML8.app` or `StarUML.app` in /Applications. Other systems use `staruml` on PATH. Set `STARUML_CLI` to specify the executable. No npm packages are needed.

Run from the extension folder with Node.js 20+. Helper writes stop on existing files unless you append `--overwrite`.

```sh
# One-time SQL export
node export.js samples/employee_department.mdj ./sql --sql-only
# SQL and TypeScript
node export.js samples/shop.mdj ./shop
# Compare with an existing export
node export.js samples/shop.mdj ./old-shop --verify
```

In the Script Console, `app.commands.execute('psqlddl:sql')` returns just SQL. `app.commands.execute('psqlddl:export', {foreignKeyConstraint: false})` returns all outputs. The legacy `psqlddl:generate` command returns file contents in memory. The CLI handles disk writes.

For corrected SQL in one call, use `app.commands.execute('psqlddl:sql', {legacyOutput: false})`. This leaves your preferences unchanged. Select the combined DDL by the data model name with spaces replaced by underscores and letters converted to lowercase. For example, `Order History` produces `order_history_ddl.sql`. Save only the matching entry next to the MDJ. Entities owned by a diagram have separate create and drop scripts.

## TypeScript output

See [shop.mdj](samples/shop.mdj) for an example. Each entity directly under a data model generates files in `entity/`, `vo/`, `converter/` and `dao/`. The combined `<model>_ddl.sql` drops and recreates tables. Diagram-owned entities produce diagram SQL only.

Use TypeScript identifiers for entity and column names. The templates target the existing application layout (`@/lib/...`, `pg`, `sql-template-strings` and application utility classes). They use model names for DAO queries. SQL tag overrides apply to DDL. Types without a known TypeScript mapping are emitted as `unknown`. For collection properties, set a tag such as `ref#[Contact]` with value `contacts` and define a primary key on the referenced entity. A single reference uses `ref#Contact`. DAOs omit update and delete when no primary or unique key identifies a row, and omit update when no column is updatable.

## Development

Edit `extension.js`, `generator.js`, `controller.js` or `codegen-utils.js`, then run `npm run build` and `npm test`. Keep the generated `main.js` with the extension. The tests run without a StarUML session. To verify with StarUML, run the Controller example and check the generated SQL. With the optional helper, a full export of the employee model produces 10 files and the shop model produces 17, including hidden files.

## Generation rules

The generator uses the following ERD elements.

+ `Project`: provides the database name, either derived from its name or through the `database` tag. If the tag is not present one will be created with the actual name.
+ `Data Model`: part of a `Project`, it gives the schema where all member tables will be created. The schema name is provided by the `schema` tag, default value being `public` if none is defined.
+ `ER Diagram`: groups all the Entities. Each entity will be transformed into a table and at this level the user can provide a table name prefix for them using the tag `prefix`.
+ `Entity`: provides table description. The table name is composed of the `ER Diagram` prefix (optional) and the entity name. The `table` tag can be used to override the `Entity` name.
+ `Column`: generates a table column. The column name is derived from the name but the `column` tag can be used to override it. The default value can be stored in the `default` tag.

### Index and constraints creation
- primary key: each column marked as primary key will be part of the primary key constraint.
- foreign key: each column marked as foreign key will have its own index
- unique constraint: the columns marked as unique will be part of the table's unique constraint. With this version only one unique constraint is generated per table.
- reference constraints: for a foreign key column with the reference field populated, a reference constraint will be created.

### Type mapping
The integer columns with length `-1` will be mapped to the equivalent serial type. For instance `BIGINT` with length `-1` will be mapped to `BIGSERIAL`.

| StarUML Type | PostgreSQL type | Note |
| --- | --- | --- |
| VARCHAR | varchar| length can be used for maximum size|
| BOOLEAN | boolean| length is not used |
|INTEGER|integer| serial if length is set to -1|
|CHAR|char|length can be used for size|
|BINARY|bytea| length is ignored |
|VARBINARY|bytea| length is ignored |
|BLOB|bytea| length is ignored |
|TEXT|text| length is not used |
|SMALLINT|smallint|smallserial with length -1|
|BIGINT|bigint|bigserial if length is -1 |
|DECIMAL|numeric| length is used |
|NUMERIC|numeric| length is used|
|FLOAT|real| length is ignored|
|DOUBLE|double precision| length is ignored|
|BIT|bit| length is used |
|DATE|date| length is not used |
|TIME|time without time zone| length is not used |
|DATETIME|timestamp with time zone| length is not used|
|TIMESTAMPTZ|timestamp with time zone| length is not used|
|TIMESTAMP|timestamp without time zone| length is not used|
|POINT|point||
|POLYGON|polygon||
| enum | [table]_[column] type | enumeration type named with the provided pattern |

### Generated files name pattern

For ease of use the files are generated following specific patterns. In general the files are in pairs, one ending in `_create` for the object creation and one ending in `_drop` that will clear all objects from the database.

| Type | Creation filename pattern | Removal filename pattern | Deployment notes |
| --- | --- | --- | --- |
| Database | `db_create.sql` | `db_drop.sql` | Unless the database name is changed these files needs to be run once |
| Schema | `schema_create.sql` | `schema_drop.sql` | If schema name changes these files need to be run followed by the table ones |
| Diagram Tables | `<model name>_<diagram name>_create.sql` | `<model name>_<diagram name>_drop.sql` | Code for all the children diagram entities|
| Schema tables |  `<model name>_table_create.sql` | `<model name>_table_drop.sql` | Code for all the children data model entities|

* Note: the difference between diagram and schema tables is given by the model owner: the diagram entities that are moved under a diagram are diagram tables, the others (default) are schema's.

### File deployment

Once files are generated or changed, you have to deploy or re-deploy them into your database server. Connect to the server using `psql` or your favorite client and deploy the files based on the scenarios below.

* Note: if you choose to have reference constraints please deploy the file accordingly.

#### Initial deployment.
It is assumed that the DDL is generated for the first time. The files should be deployed in the following order.
- deploy the database creation file, for instance from the `psql` prompt: `\i db_create.sql`
- deploy the schema creation files, `\i schema_create.sql`
- for each data model deploy the table file or files.

#### Remove the tables.
Tables should be removed if model changes are made to them. Identify the specific data model or diagram where the table are and run the specific script ending with `_drop.sql`.

#### Clean up the database.
Run `db_drop.sql`.

### User tags

It is possible to assist with the code generation through custom tags with specific names. The code generation will normally use the model names to generate the SQL ones but that can be overridden.

| Tag | Level | Description |
| --- | --- | --- |
| `database` | `Project` | Overrides the database name given by the normalized project name |
| `prefix` | `ERDDiagram` | Gives the prefix of all the table names of the diagram |
| `schema` | `ERDDataModel` | Indicates the schema where the tables will be created |
| `table` | `Entity` | Override the table name otherwise given by the normalized `Entity` name |
| `constraint` | `Entity` | (example)<br> tag name: constraint<br>value: CONSTRAINT UNIQUE (column1, column2) |
| `index#Index Name` | `Entity` | (example)<br> tag name: index#IndexName<br>value: CREATE INDEX IndexName ON TableName (column1, column2) |
| `sequence#Sequence Name` | `Entity` | (example)<br> tag name: sequence#SequenceName<br>value: CREATE SEQUENCE SequenceName |
| `column` | `Column` | Override the column name, otherwise given by the `Column` name |
| `default` | `Column` | Gives the default column value. The string value is taken as is so user needs to be aware of specific database syntax |
| `enum` | `Column` | Gives the column comma separated enumeration elements |

- Spaces in model names become underscores. Database, schema and SQL file names are lowercased. Table and column names keep their case in the generated text.

The override tags are used to separate the high level model from the physical model. The model table name may be user/business friendly but the generated one may follow specific constraints that can be hard to follow at the high level.
For example, the `User` table can be problematic in a real schema as `User` is a keyword but it makes perfect sense while building the model; the database name for this table may end up being `cex_people_usr`.

## Enumeration types

Postgresql supports enumeration for column value and the plugin allows the user to define them using the `enum` custom tag. The user can declare the column type as `enum` and then add the custom `enum` tag on the column.
The `value` text field should have the list of possible values. The plugin will subsequently create a dedicated enumeration type with the name pattern `table_column`.

In order to facilitate the usage of enumeration values, an implicit character varying conversion cast is created; as such the user can use the enumeration values as strings without an explicit casting.

In the included example, the Employee status field is a (permanent, temporary) enumeration.

## Options

The following preferences are currently available:

| Preference | Description |
| --- | --- |
| `Owner` | Postgresql object owner, only one for entire model |
| `Storage tablespace` | Database storage tablespace name |
| `Storage character set` | Database storage character set |
| `Database collation` | Collation list |
| `Generate Foreign Key Constraints` | Generate foreign key constraints when column reference field is populated |
| `Use tab` | use `TAB` for indentation |
| `Indent spaces` | Number of spaces to be used for indentation if tab use is off |

## Contributions

Any contributions are welcome. If you find a bug or have a suggestion, please post as an issue.

## Notes.

By default the entities when dropped into the diagram view are added in the model as diagram siblings. They can be manually moved into the diagram manually to achieve a similar structure with the sample included.
However the generator accommodates for both cases.
