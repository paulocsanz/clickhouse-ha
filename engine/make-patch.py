#!/usr/bin/env python3
"""Writes the Railway engine patch into one ClickHouse source tree.

usage: make-patch.py <clickhouse source root>

In a `Replicated` database, CREATE with a plain engine of the MergeTree family gets the
`Replicated` engine of the same name. The edit is the same on every release; what differs is how
the release spells settings, temporary tables and the inner tables of views, so the text is
generated from what the file itself uses. Fails, changing nothing, when a spot it needs is not
there exactly once.
"""
import pathlib
import sys

root = pathlib.Path(sys.argv[1])
path = root / "src/Interpreters/InterpreterCreateQuery.cpp"
text = path.read_text()
if "useReplicatedEngineInReplicatedDatabase" in text:
    sys.exit("already patched: restore the file first (git checkout -- %s)" % path.relative_to(root))


def once(needle):
    if text.count(needle) != 1:
        sys.exit("expected exactly one %r, found %d" % (needle, text.count(needle)))
    return needle


RESTRICTION = "database_replicated_allow_only_replicated_engine"
# From 24.10 a file reads a setting as settings[Setting::name] and declares it at the top.
declared = "    extern const SettingsBool %s;\n" % RESTRICTION
settings_are_declared = declared in text
settings_text = "".join(
    p.read_text() for p in (root / "src/Core/Settings.h", root / "src/Core/Settings.cpp") if p.exists()
)
# Present and unused in the open-source server from 24.5; used here as the way to turn the rewrite off.
has_cloud_mode = "cloud_mode_engine" in settings_text


def setting(name):
    return "settings[Setting::%s]" % name if settings_are_declared else "settings.%s" % name


temporary = "create.isTemporary()" if "create.isTemporary()" in text else "create.temporary"
# From 24.8 a materialized view keeps the engine of its inner table apart from the view's own storage.
has_view_targets = "create.targets" in text

off = " || %s != 1" % setting("cloud_mode_engine") if has_cloud_mode else ""
off_doc = ", and `cloud_mode_engine = 0` turns it off" if has_cloud_mode else ""
targets = (
    """    if (create.targets)
        for (auto & target : create.targets->targets)
            if (target.inner_engine)
                use_replicated(target.inner_engine->as<ASTStorage>());
"""
    if has_view_targets
    else ""
)

helper = """/// Railway build. In a `Replicated` database, a table defined with a plain engine of the MergeTree
/// family is created with the `Replicated` engine of the same name, so its rows reach every replica.
/// It applies exactly where the stock server refuses the table
/// (`%(restriction)s = 1`)%(off_doc)s.
/// The engine arguments are kept: every `Replicated*MergeTree` accepts its own arguments with the
/// path in Keeper and the replica name left out.
static void useReplicatedEngineInReplicatedDatabase(ASTCreateQuery & create, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (create.attach || %(temporary)s || !%(restricted)s%(off)s)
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

""" % {
    "restriction": RESTRICTION,
    "off_doc": off_doc,
    "temporary": temporary,
    "restricted": setting(RESTRICTION),
    "off": off,
    "targets": targets,
}

definition = once(
    "InterpreterCreateQuery::TableProperties InterpreterCreateQuery::getTablePropertiesAndNormalizeCreateQuery("
)
call = once("    setEngine(create);\n")
if settings_are_declared and has_cloud_mode:
    if "cloud_mode_engine" in text:
        sys.exit("the file already names cloud_mode_engine")
    text = text.replace(once(declared), "    extern const SettingsUInt64 cloud_mode_engine;\n" + declared)
text = text.replace(definition, helper + definition)
text = text.replace(call, call + "    useReplicatedEngineInReplicatedDatabase(create, getContext());\n")
path.write_text(text)
print(
    "patched: settings %s, off switch %s, %s, view targets %s"
    % (
        "declared per file" if settings_are_declared else "as members",
        "cloud_mode_engine" if has_cloud_mode else "none",
        temporary,
        "yes" if has_view_targets else "no",
    )
)
