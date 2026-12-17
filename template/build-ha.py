#!/usr/bin/env python3
"""Writes template/clickhouse-ha.json, the overlay that turns the standalone
ClickHouse service into a cluster: the service itself as the first replica,
more replicas, three Keeper nodes and the HAProxy edge.

The slot ids are fixed so the file is stable across runs.
"""
import json
import pathlib

IMAGE = "ghcr.io/railwayapp-templates/clickhouse-ha:26.8"
ICON = "https://devicons.railway.app/i/clickhouse.svg"
MOUNT = "/var/lib/clickhouse"
# Scheduled volume backups of a replica, as on the stock Postgres templates.
BACKUPS = ["MONTHLY", "WEEKLY", "DAILY"]
ROOT = "ClickHouse-1"
ROOT_ID = "0c1f6a52-6f0e-4f5e-9d53-5a2f0f3c9a01"
REPLICA_ID = "0c1f6a52-6f0e-4f5e-9d53-5a2f0f3c9a02"
KEEPER_IDS = [f"0c1f6a52-6f0e-4f5e-9d53-5a2f0f3c9b0{n}" for n in (1, 2, 3)]
EDGE_ID = "0c1f6a52-6f0e-4f5e-9d53-5a2f0f3c9c01"
EDGE = "ClickHouse HA"


def var(value, **extra):
    return {"defaultValue": value, **extra}


def root_ref(name):
    return "${{" + ROOT + "." + name + "}}"


def domain(service):
    return "${{" + service + ".RAILWAY_PRIVATE_DOMAIN}}"


keepers = [f"Keeper-{n}" for n in (1, 2, 3)]

# What the standalone template already set: kept as the service has it.
kept = {
    "CLICKHOUSE_USER": "railway",
    "CLICKHOUSE_PASSWORD": '${{ secret(32, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ") }}',
    "CLICKHOUSE_DB": "railway",
    "CLICKHOUSE_HOST": "${{RAILWAY_PRIVATE_DOMAIN}}",
    "CLICKHOUSE_PORT": "8123",
    "CLICKHOUSE_NATIVE_PORT": "9000",
    "DATABASE_URL": "http://${{CLICKHOUSE_USER}}:${{CLICKHOUSE_PASSWORD}}@${{RAILWAY_PRIVATE_DOMAIN}}:8123/${{CLICKHOUSE_DB}}",
    "DATABASE_TCP_URL": "clickhouse://${{CLICKHOUSE_USER}}:${{CLICKHOUSE_PASSWORD}}@${{RAILWAY_PRIVATE_DOMAIN}}:9000/${{CLICKHOUSE_DB}}",
    "SSL_CERT_DAYS": "820",
    "RAILWAY_DEPLOYMENT_DRAINING_SECONDS": "60",
}
# What the cluster adds on the first replica; the others point at these.
cluster = {
    "CLICKHOUSE_REPLICATION_ENABLED": "true",
    "CLICKHOUSE_KEEPER_HOSTS": ",".join(f"{domain(k)}:9181" for k in keepers),
    # Generated on Keeper-1 and referenced here: applied on top of an existing
    # service, a generated variable on the root is skipped.
    "CLICKHOUSE_INTERSERVER_PASSWORD": "${{" + keepers[0] + ".CLICKHOUSE_INTERSERVER_PASSWORD}}",
    # The secret the replicas authenticate to Keeper with; same place, same reason.
    "CLICKHOUSE_KEEPER_PASSWORD": "${{" + keepers[0] + ".CLICKHOUSE_KEEPER_PASSWORD}}",
    "CLICKHOUSE_TLS_EXTRA_HOSTNAMES": domain(EDGE),
}

root_variables = {name: var(value, preserveExisting=True) for name, value in kept.items()}
root_variables.update({name: var(value) for name, value in cluster.items()})

# The two variables that decide the system log tables, read from the
# standalone template so both start with the same tables. A server that
# already has them keeps its own.
_standalone = json.loads(pathlib.Path(__file__).with_name("clickhouse.json").read_text())
(_standalone_service,) = _standalone["services"].values()
system_logs = {
    name: _standalone_service["variables"][name]
    for name in ["CLICKHOUSE_LOG_RETENTION_DAYS", "CLICKHOUSE_EXTRA_CONFIG_XML"]
}


def optional(name):
    # Emptying the XML is a choice; the deploy dialog would ask for it otherwise.
    return {"isOptional": True} if system_logs[name]["isOptional"] else {}


root_variables.update({
    name: var(declared["defaultValue"], preserveExisting=True, **optional(name))
    for name, declared in system_logs.items()
})

replica_variables = {
    name: var(root_ref(name))
    for name in [
        "CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD", "CLICKHOUSE_DB", "CLICKHOUSE_PORT",
        "CLICKHOUSE_NATIVE_PORT", "SSL_CERT_DAYS", "RAILWAY_DEPLOYMENT_DRAINING_SECONDS",
        *cluster,
    ]
}
replica_variables.update({name: var(root_ref(name), **optional(name)) for name in system_logs})
replica_variables.update({
    "CLICKHOUSE_HOST": var("${{RAILWAY_PRIVATE_DOMAIN}}"),
    "DATABASE_URL": var(kept["DATABASE_URL"]),
    "DATABASE_TCP_URL": var(kept["DATABASE_TCP_URL"]),
    # Only the first replica registers databases in Keeper; the others join them.
    "CLICKHOUSE_REPLICA_JOIN_ONLY": var("true"),
    # One CA for the cluster: the first replica signs this one's certificate.
    "CLICKHOUSE_CA_HOST": var(domain(ROOT)),
})


def data_node(slot_id, name, variables, badge_variant, **extra):
    return {
        "icon": ICON,
        "name": name,
        "deploy": {"requiredMountPath": MOUNT, "restartPolicyType": "ALWAYS"},
        "source": {"image": IMAGE},
        "variables": variables,
        "volumeMounts": {slot_id: {"mountPath": MOUNT, "backupSchedules": BACKUPS}},
        "replicaConfig": {"scalable": True, "minReplicas": 1, "maxReplicas": 5},
        "clusterDisplay": {"badge": "Replica", "badgeVariant": badge_variant},
        **extra,
    }


services = {
    ROOT_ID: data_node(
        ROOT_ID, ROOT, root_variables, "primary",
        clusterRole="root",
        haActiveVariable="CLICKHOUSE_REPLICATION_ENABLED",
        # The same declaration as the standalone template's. A server that
        # came from the upstream image carries none, and its node images are
        # this repository's, which no image name in the dashboard selects:
        # without it the cluster's Database tab does not know its engine.
        databaseSpec={
            "protocol": "clickhouse",
            "credentials": {
                "user": "CLICKHOUSE_USER",
                "password": "CLICKHOUSE_PASSWORD",
                "database": "CLICKHOUSE_DB",
                "passwordReset": "redeploy",
            },
        },
        clusterWiring={
            "coordinatorPort": 9181,
            "coordinatorHostsVariable": "CLICKHOUSE_KEEPER_HOSTS",
            "dataNodesVariable": "CLICKHOUSE_NODES",
            "dataNodesEntryFormat": "{host}",
            "dataNodeHealthCheck": {"path": "/health", "port": 8080},
            # 200 only on this service, and only while it holds everything the
            # other replicas hold: the revert to standalone keeps it alone.
            "dataNodeRoleCheck": {"path": "/role", "port": 8080},
            "internalNodeHealthCheck": {"path": "/health", "port": 8080},
            "edgeHealthCheck": {"path": "/stats", "port": 8404},
            # Every replica takes writes: there is no primary to show, promote
            # or fail over to.
            "dataNodesAllWritable": True,
        },
        haConversionConfig={
            # The dashboard shows this in the dialog that confirms the conversion.
            "description": (
                "This will convert your ClickHouse server to a cluster: replicas that each hold all the data, "
                "ClickHouse Keeper for coordination and HAProxy in front. The server restarts and converts each "
                "MergeTree table to its replicated engine, which takes longer the more parts a table has. Tables "
                "of other engines, such as Log or Join, do not replicate: their rows stay on the first replica."
            ),
            "replica": {
                "label": "ClickHouse Replicas",
                "nodeLabel": "ClickHouse",
                "description": "Added to the existing server. Every replica takes reads and writes",
                "options": [1, 2, 3, 4],
                "defaultValue": 1,
            },
            "internal": {
                "label": "Coordinator Nodes",
                "nodeLabel": "Keeper",
                "options": [3],
                "defaultValue": 3,
            },
            "edge": {
                "label": "Reverse Proxies",
                "nodeLabel": "HAProxy",
                "description": "HAProxy instances routing to a healthy replica",
                "options": [1, 2],
                "defaultValue": 2,
            },
            # 23.3 is the oldest release both suites pass on; the image build
            # checks the same. Every node runs the image of the minor the
            # standalone server ran: the conversion never changes the version.
            "supportedImageMajorVersions": [23, 24, 25, 26],
            "minimumImageMinorVersion": "23.3",
            "pinToMinorVersion": True,
            # HAProxy serves the HTTP interface here, so a Railway domain on
            # the database moves to it at conversion.
            "edgeHttpPort": 8123,
        },
    ),
    REPLICA_ID: data_node(
        REPLICA_ID, "ClickHouse-2", replica_variables, "secondary",
        clusterRole="replica", parentServiceId=ROOT,
    ),
}

for slot_id, name in zip(KEEPER_IDS, keepers):
    services[slot_id] = {
        "icon": ICON,
        "name": name,
        "deploy": {"requiredMountPath": MOUNT, "restartPolicyType": "ALWAYS"},
        "source": {"image": IMAGE},
        "variables": {
            "CLICKHOUSE_MODE": var("keeper"),
            # The same list, in the same order, on every node: a node's Raft id
            # is its position in it.
            "KEEPER_RAFT_HOSTS": var(
                ",".join(domain(k) for k in keepers) if name == keepers[0]
                else "${{" + keepers[0] + ".KEEPER_RAFT_HOSTS}}"
            ),
            # Keeper reads neither: the first Keeper holds the secrets the
            # replicas authenticate with, to each other and to Keeper (see
            # `cluster` above).
            **({
                "CLICKHOUSE_INTERSERVER_PASSWORD": var("${{secret(32)}}"),
                "CLICKHOUSE_KEEPER_PASSWORD": var("${{secret(32)}}"),
            } if name == keepers[0] else {}),
        },
        "volumeMounts": {slot_id: {"mountPath": MOUNT}},
        "clusterRole": "internal",
        "parentServiceId": ROOT,
        "replicaConfig": {"scalable": False},
        "clusterDisplay": {"badge": "Keeper", "badgeVariant": "muted"},
    }

# The names the community ClickHouse template gives its connection variables.
# Converting a service repoints every reference other services hold from it
# to the edge, variable name unchanged: a name the edge lacks renders empty
# there (`${{ClickHouse.DATABASE_URL}}` became an empty string).
_credentials = root_ref("CLICKHOUSE_USER") + ":" + root_ref("CLICKHOUSE_PASSWORD")
_database = root_ref("CLICKHOUSE_DB")
community_names = {
    "HOST": var("${{RAILWAY_PRIVATE_DOMAIN}}"),
    "PORT": var("8123"),
    "HOST_PORT": var("${{HOST}}:${{PORT}}"),
    "DATABASE_URL": var("http://" + _credentials + "@${{HOST}}:${{PORT}}/" + _database),
    "DATABASE_JDBC_URL": var("jdbc:clickhouse://" + _credentials + "@${{HOST}}:${{PORT}}/" + _database),
    # The public ones resolve once the edge holds the public domain.
    "PUBLIC_HOST": var("${{RAILWAY_PUBLIC_DOMAIN}}"),
    "PUBLIC_PORT": var("443"),
    "PUBLIC_HOST_PORT": var("${{PUBLIC_HOST}}:${{PUBLIC_PORT}}"),
    "PUBLIC_DATABASE_URL": var("https://" + _credentials + "@${{PUBLIC_HOST}}:${{PUBLIC_PORT}}/" + _database),
    "PUBLIC_DATABASE_JDBC_URL": var(
        "jdbc:clickhouse://" + _credentials + "@${{PUBLIC_HOST}}:${{PUBLIC_PORT}}/" + _database
    ),
}

services[EDGE_ID] = {
    "icon": "https://cms.railway.com/media/haproxy-icon.svg",
    "name": EDGE,
    "deploy": {"numReplicas": 2, "restartPolicyType": "ALWAYS"},
    "source": {"image": IMAGE},
    "variables": {
        "CLICKHOUSE_MODE": var("edge"),
        "CLICKHOUSE_NODES": var(",".join(domain(n) for n in (ROOT, "ClickHouse-2"))),
        "HEALTH_CHECK_PORT": var("8080"),
        "HAPROXY_MAX_CONN": var("10000"),
        "HAPROXY_TIMEOUT_CONNECT": var("10s"),
        "HAPROXY_TIMEOUT_CLIENT": var("30m"),
        "HAPROXY_TIMEOUT_SERVER": var("30m"),
        "HAPROXY_TIMEOUT_CHECK": var("3s"),
        "HAPROXY_CHECK_INTERVAL": var("3s"),
        "CLICKHOUSE_USER": var(root_ref("CLICKHOUSE_USER")),
        "CLICKHOUSE_PASSWORD": var(root_ref("CLICKHOUSE_PASSWORD")),
        "CLICKHOUSE_DB": var(root_ref("CLICKHOUSE_DB")),
        "CLICKHOUSE_HOST": var("${{RAILWAY_PRIVATE_DOMAIN}}"),
        "CLICKHOUSE_PORT": var("8123"),
        "CLICKHOUSE_NATIVE_PORT": var("9000"),
        "DATABASE_TCP_URL": var(
            "clickhouse://" + root_ref("CLICKHOUSE_USER") + ":" + root_ref("CLICKHOUSE_PASSWORD")
            + "@${{RAILWAY_PRIVATE_DOMAIN}}:9000/" + root_ref("CLICKHOUSE_DB")
        ),
        # The names the standalone template gave its two URLs before they were
        # DATABASE_URL and DATABASE_TCP_URL. A service deployed then still
        # has them, and converting it repoints what references them to this
        # service: they have to be here.
        "CLICKHOUSE_URL": var(
            "http://" + root_ref("CLICKHOUSE_USER") + ":" + root_ref("CLICKHOUSE_PASSWORD")
            + "@${{RAILWAY_PRIVATE_DOMAIN}}:8123/" + root_ref("CLICKHOUSE_DB")
        ),
        "CLICKHOUSE_NATIVE_URL": var("${{DATABASE_TCP_URL}}"),
        **community_names,
    },
    "clusterRole": "edge",
    "parentServiceId": ROOT,
    "replicaConfig": {"scalable": False},
    "clusterDisplay": {"badge": "HAProxy", "badgeVariant": "secondary"},
}

# What the template page and the deploy dialog say about each variable. The
# shared ones read as the standalone template's do. A variable with no entry
# stops the build: the listing shows a name with nothing under it otherwise.
_node = {
    "CLICKHOUSE_USER": "User created at boot.",
    "CLICKHOUSE_PASSWORD": "Password of the user. Applied on every boot, so changing it takes a redeploy.",
    "CLICKHOUSE_DB": "Database created on first boot.",
    "CLICKHOUSE_HOST": "Private domain of this replica.",
    "CLICKHOUSE_PORT": "HTTP interface port.",
    "CLICKHOUSE_NATIVE_PORT": "Native protocol port.",
    "DATABASE_URL": "Private URL of this replica's HTTP interface. Applications use the one on ClickHouse HA.",
    "DATABASE_TCP_URL": "Private URL of this replica's native protocol. Applications use the one on ClickHouse HA.",
    "SSL_CERT_DAYS": "Validity of the server certificate, in days.",
    "RAILWAY_DEPLOYMENT_DRAINING_SECONDS": "Time the server gets to stop cleanly on a redeploy.",
    **{name: declared["description"] for name, declared in system_logs.items()},
    "CLICKHOUSE_REPLICATION_ENABLED": "Runs the server as a replica of the cluster.",
    "CLICKHOUSE_KEEPER_HOSTS": "ClickHouse Keeper nodes the replicas coordinate through.",
    "CLICKHOUSE_INTERSERVER_PASSWORD": "Secret the replicas authenticate to each other with.",
    "CLICKHOUSE_KEEPER_PASSWORD": "Secret the replicas authenticate to Keeper with.",
    "CLICKHOUSE_TLS_EXTRA_HOSTNAMES": "More names for the server certificate: the private domain of ClickHouse HA.",
    "CLICKHOUSE_REPLICA_JOIN_ONLY": "Joins the databases the first replica registered in Keeper and never registers one itself.",
    "CLICKHOUSE_CA_HOST": "Replica that signs this one's certificate, so the cluster has one certificate authority.",
}
_keeper = {
    "CLICKHOUSE_MODE": "Runs this service as a ClickHouse Keeper node.",
    "KEEPER_RAFT_HOSTS": "Keeper nodes, in the same order on every node: a node's Raft id is its position in the list.",
    "CLICKHOUSE_INTERSERVER_PASSWORD": "Secret the replicas authenticate to each other with. Generated here; the replicas reference it.",
    "CLICKHOUSE_KEEPER_PASSWORD": "Secret the replicas authenticate to Keeper with. Generated here; the replicas reference it.",
}
_edge = {
    "CLICKHOUSE_MODE": "Runs this service as the HAProxy entry point of the cluster.",
    "CLICKHOUSE_NODES": "Replicas HAProxy routes to.",
    "HEALTH_CHECK_PORT": "Port of this service's health endpoint.",
    "HAPROXY_MAX_CONN": "Most connections HAProxy holds at once.",
    "HAPROXY_TIMEOUT_CONNECT": "Time HAProxy waits to open a connection to a replica.",
    "HAPROXY_TIMEOUT_CLIENT": "Time a client connection may stay idle. A long query holds it idle until it answers.",
    "HAPROXY_TIMEOUT_SERVER": "Time a replica may stay silent. A long query holds it silent until it answers.",
    "HAPROXY_TIMEOUT_CHECK": "Time a replica gets to answer a health check.",
    "HAPROXY_CHECK_INTERVAL": "Time between two health checks of a replica.",
    "CLICKHOUSE_USER": _node["CLICKHOUSE_USER"],
    "CLICKHOUSE_PASSWORD": "Password of the user. It is the first replica's.",
    "CLICKHOUSE_DB": _node["CLICKHOUSE_DB"],
    "CLICKHOUSE_HOST": "Private domain of the cluster, served by HAProxy.",
    "CLICKHOUSE_PORT": _node["CLICKHOUSE_PORT"],
    "CLICKHOUSE_NATIVE_PORT": _node["CLICKHOUSE_NATIVE_PORT"],
    "CLICKHOUSE_URL": "Same as DATABASE_URL, under the name the standalone template used before.",
    "DATABASE_TCP_URL": "Private URL of the native protocol, through HAProxy.",
    "CLICKHOUSE_NATIVE_URL": "Same as DATABASE_TCP_URL, under the name the standalone template used before.",
    "HOST": "Private domain of the cluster, served by HAProxy.",
    "PORT": "HTTP interface port.",
    "HOST_PORT": "Private host and port of the HTTP interface.",
    "DATABASE_URL": "Private URL of the HTTP interface, through HAProxy.",
    "DATABASE_JDBC_URL": "Private JDBC URL, through HAProxy.",
    "PUBLIC_HOST": "Public domain of this service, once it has one.",
    "PUBLIC_PORT": "Port of the public domain.",
    "PUBLIC_HOST_PORT": "Public host and port, once this service has a public domain.",
    "PUBLIC_DATABASE_URL": "Public URL of the HTTP interface, once this service has a public domain.",
    "PUBLIC_DATABASE_JDBC_URL": "Public JDBC URL, once this service has a public domain.",
}
for service in services.values():
    role = service["clusterRole"]
    descriptions = _edge if role == "edge" else _keeper if role == "internal" else _node
    for name, variable in service["variables"].items():
        variable["description"] = descriptions[name]

out = pathlib.Path(__file__).with_name("clickhouse-ha.json")
out.write_text(json.dumps({"services": services}, indent=2) + "\n")
print(f"wrote {out} with {len(services)} services")
