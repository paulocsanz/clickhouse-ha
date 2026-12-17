#!/usr/bin/env python3
"""Writes the Railway engine patch into one ClickHouse source tree.

usage: make-patch.py <clickhouse source root>

Two changes, each exactly where the stock server leaves a replicated cluster half served:

1. In a `Replicated` database, CREATE with a plain engine of the MergeTree family gets the
   `Replicated` engine of the same name (InterpreterCreateQuery.cpp).
2. On a server whose macros name a cluster for it (`railway_databases_cluster`, with
   `railway_databases_path`), a database created with no engine, or with `Atomic`, is created
   `Replicated` on every replica of that cluster, and DROP DATABASE of a `Replicated` database
   runs on every replica (InterpreterCreateQuery.cpp, InterpreterDropQuery.cpp). Without those
   macros nothing of this second change runs. They are macros because the server takes any macro,
   and refuses to start on a configuration element it does not know (from 25.x).

The edits are the same on every release; what differs is how the release spells settings,
temporary tables, the inner tables of views and AST pointers, so the text is generated from what
each file itself uses. Fails, changing nothing, when a spot it needs is not there exactly once.
"""
import pathlib
import sys

root = pathlib.Path(sys.argv[1])
CREATE = root / "src/Interpreters/InterpreterCreateQuery.cpp"
DROP = root / "src/Interpreters/InterpreterDropQuery.cpp"
create = CREATE.read_text()
drop = DROP.read_text()
for path, text in ((CREATE, create), (DROP, drop)):
    if "Railway build." in text:
        sys.exit("already patched: restore the file first (git checkout -- %s)" % path.relative_to(root))


def once(text, needle):
    if text.count(needle) != 1:
        sys.exit("expected exactly one %r, found %d" % (needle, text.count(needle)))
    return needle


RESTRICTION = "database_replicated_allow_only_replicated_engine"
CLUSTER_MACRO = "railway_databases_cluster"
PATH_MACRO = "railway_databases_path"
settings_text = "".join(
    p.read_text() for p in (root / "src/Core/Settings.h", root / "src/Core/Settings.cpp") if p.exists()
)
# Present and unused in the open-source server from 24.5; used here as the way to turn the patch off.
has_cloud_mode = "cloud_mode_engine" in settings_text
off_doc = ", and `cloud_mode_engine = 0` turns it off" if has_cloud_mode else ""


def spelling(text):
    """How this file reads a setting: from 24.10 as settings[Setting::name], declared at its top."""
    declared = "namespace Setting\n{\n" in text
    read = (lambda name: "settings[Setting::%s]" % name) if declared else (lambda name: "settings.%s" % name)
    off = " || %s != 1" % read("cloud_mode_engine") if has_cloud_mode else ""
    return declared, "!%s%s" % (read(RESTRICTION), off)


def declare(text, names):
    """Adds the declarations this file lacks to its `namespace Setting` block."""
    block = once(text, "namespace Setting\n{\n")
    lines = "".join(
        "    extern const %s %s;\n" % (kind, name)
        for kind, name in names
        if "extern const %s %s;" % (kind, name) not in text
    )
    return text.replace(block, block + lines)


def include(text, headers):
    """Adds the headers before the file's first `namespace DB`."""
    at = text.index("\nnamespace DB\n")
    return text[:at] + "".join("\n#include <%s>" % h for h in headers) + "\n" + text[at:]


SETTINGS = [("SettingsBool", RESTRICTION)] + ([("SettingsUInt64", "cloud_mode_engine")] if has_cloud_mode else [])
INITIAL = "context->getClientInfo().query_kind != ClientInfo::QueryKind::INITIAL_QUERY"
HEADERS = ["Interpreters/ClientInfo.h", "Interpreters/DatabaseCatalog.h", "Common/Macros.h"]

# ---------------------------------------------------------------- InterpreterCreateQuery.cpp

declared, not_ours = spelling(create)
temporary = "create.isTemporary()" if "create.isTemporary()" in create else "create.temporary"
# From 24.8 a materialized view keeps the engine of its inner table apart from the view's own storage.
has_view_targets = "create.targets" in create
# From 26.1 an AST node is held by an intrusive pointer.
make = "make_intrusive" if "make_intrusive<" in create else "std::make_shared"
targets = (
    """    if (create.targets)
        for (auto & target : create.targets->targets)
            if (target.inner_engine)
                use_replicated(target.inner_engine->as<ASTStorage>());
"""
    if has_view_targets
    else ""
)

create_helpers = """/// Railway build. In a `Replicated` database, a table defined with a plain engine of the MergeTree
/// family is created with the `Replicated` engine of the same name, so its rows reach every replica.
/// It applies exactly where the stock server refuses the table
/// (`%(restriction)s = 1`)%(off_doc)s.
/// The engine arguments are kept: every `Replicated*MergeTree` accepts its own arguments with the
/// path in Keeper and the replica name left out.
static void useReplicatedEngineInReplicatedDatabase(ASTCreateQuery & create, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (create.attach || %(temporary)s || %(not_ours)s)
        return;

    const String database_name = create.database ? create.getDatabase() : context->getCurrentDatabase();
    const auto database = DatabaseCatalog::instance().tryGetDatabase(database_name);
    if (!database || database->getEngineName() != "Replicated")
        return;

    const auto & engines = StorageFactory::instance().getAllStorages();
    auto use_replicated = [&](ASTStorage * storage)
    {
        if (!storage || !storage->engine)
            return;
        String & name = storage->engine->name;
        if (name.ends_with("MergeTree") && !name.starts_with("Replicated") && engines.contains("Replicated" + name))
            name = "Replicated" + name;
    };

    use_replicated(create.storage);
%(targets)s}

/// Railway build. On a server whose macros name a cluster for it (`%(cluster_macro)s` and
/// `%(path_macro)s`: the image declares them on a replicated server), a database created
/// with no engine, or with `Atomic`, is created `Replicated` under that path in Keeper, on every replica
/// of that cluster, by the statement itself: the next statement finds the database on whichever replica it reaches.
/// The stock server creates it on the replica that got the statement and nowhere else. Same
/// switches as the table engine above. Left alone: a name that is not letters, digits and `_`
/// (the path in Keeper is made of it), and a database that is already here.
static void createDatabaseOnEveryReplica(ASTCreateQuery & create, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (create.attach || !create.cluster.empty() || %(not_ours)s
        || %(initial)s)
        return;
    if (create.storage && create.storage->engine && create.storage->engine->name != "Atomic")
        return;

    const auto macros = context->getMacros()->getMacroMap();
    const auto cluster_macro = macros.find("%(cluster_macro)s");
    const auto path_macro = macros.find("%(path_macro)s");
    if (cluster_macro == macros.end() || path_macro == macros.end())
        return;
    const String & cluster = cluster_macro->second;
    const String & path = path_macro->second;
    const String name = create.getDatabase();
    const bool plain_name = !name.empty() && name.size() <= 128 && std::all_of(name.begin(), name.end(), [](char c)
    {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
    });
    if (cluster.empty() || path.empty() || !plain_name || !context->tryGetCluster(cluster)
        || DatabaseCatalog::instance().isDatabaseExist(name))
        return;

    auto engine = makeASTFunction(
        "Replicated",
        %(make)s<ASTLiteral>(path + "/" + name),
        %(make)s<ASTLiteral>(String("{shard}")),
        %(make)s<ASTLiteral>(String("{replica}")));
    if (!create.storage)
        create.set(create.storage, %(make)s<ASTStorage>());
    create.storage->setOrReplace(create.storage->engine, engine);
    /// A replica that already made the database from what Keeper lists must not fail the statement.
    create.if_not_exists = true;
    create.cluster = cluster;
}

""" % {
    "restriction": RESTRICTION,
    "off_doc": off_doc,
    "temporary": temporary,
    "not_ours": not_ours,
    "targets": targets,
    "cluster_macro": CLUSTER_MACRO,
    "path_macro": PATH_MACRO,
    "initial": INITIAL,
    "make": make,
}

definition = once(
    create, "InterpreterCreateQuery::TableProperties InterpreterCreateQuery::getTablePropertiesAndNormalizeCreateQuery("
)
table_call = once(create, "    setEngine(create);\n")
database_call = once(create, "    bool is_create_database = create.database && !create.table;\n")
if declared:
    create = declare(create, SETTINGS)
create = include(create, HEADERS + ["Parsers/ASTFunction.h", "Parsers/ASTLiteral.h", "algorithm"])
create = create.replace(definition, create_helpers + definition)
create = create.replace(table_call, table_call + "    useReplicatedEngineInReplicatedDatabase(create, getContext());\n")
create = create.replace(
    database_call,
    database_call + "    if (is_create_database)\n        createDatabaseOnEveryReplica(create, getContext());\n",
)

# ---------------------------------------------------------------- InterpreterDropQuery.cpp

drop_declared, drop_not_ours = spelling(drop)
drop_helper = """/// Railway build. DROP DATABASE of a `Replicated` database runs on every replica of the cluster the
/// macro `%(cluster_macro)s` names (see InterpreterCreateQuery.cpp), not only on the one
/// that got the statement: there the database would stay on the others. Same switches.
static void dropDatabaseOnEveryReplica(ASTDropQuery & drop, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (drop.kind != ASTDropQuery::Kind::Drop || drop.table || !drop.database || !drop.cluster.empty()
        || %(not_ours)s
        || %(initial)s)
        return;

    const auto macros = context->getMacros()->getMacroMap();
    const auto cluster_macro = macros.find("%(cluster_macro)s");
    if (cluster_macro == macros.end() || cluster_macro->second.empty() || !context->tryGetCluster(cluster_macro->second))
        return;
    const auto database = DatabaseCatalog::instance().tryGetDatabase(drop.getDatabase());
    if (!database || database->getEngineName() != "Replicated")
        return;

    /// A replica that no longer has the database must not fail the statement.
    drop.if_exists = true;
    drop.cluster = cluster_macro->second;
}

""" % {"cluster_macro": CLUSTER_MACRO, "not_ours": drop_not_ours, "initial": INITIAL}

drop_definition = once(drop, "BlockIO InterpreterDropQuery::execute()\n")
call = "    dropDatabaseOnEveryReplica(drop, getContext());\n"
if "drop.database && !drop.cluster.empty()" in drop:
    # From 24.8 the database's ON CLUSTER is read after the table's: before both is right for either.
    anchor = once(drop, "    if (drop.table)\n        return executeToTable(drop);\n")
    drop_call = (anchor, call + anchor)
else:
    anchor = once(
        drop,
        "    auto & drop = query_ptr->as<ASTDropQuery &>();\n"
        "    if (!drop.cluster.empty() && !maybeRemoveOnCluster(query_ptr, getContext()))\n",
    )
    first, second = anchor.split("\n", 1)
    drop_call = (anchor, first + "\n" + call + second)
if drop_declared:
    drop = declare(drop, SETTINGS)
drop = include(drop, HEADERS + ["Databases/IDatabase.h"])
drop = drop.replace(drop_definition, drop_helper + drop_definition)
drop = drop.replace(*drop_call)

CREATE.write_text(create)
DROP.write_text(drop)
print(
    "patched: settings %s, off switch %s, %s, view targets %s, %s"
    % (
        "declared per file" if declared else "as members",
        "cloud_mode_engine" if has_cloud_mode else "none",
        temporary,
        "yes" if has_view_targets else "no",
        make,
    )
)
