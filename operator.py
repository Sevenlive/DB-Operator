import base64
import os
import secrets
import string
import kopf
import kubernetes.client as k8s
import kubernetes.config as k8s_config
import pymysql
import psycopg2
import pymongo
from pymongo import MongoClient

# Load Kubernetes configuration
try:
    k8s_config.load_incluster_config()
except k8s_config.ConfigException:
    try:
        k8s_config.load_kube_config()
    except k8s_config.ConfigException:
        pass

@kopf.on.login()
def login_fn(settings: kopf.OperatorSettings, **kwargs):
    """Custom login handler for in-cluster authentication to prevent credential invalidation issues."""
    host = os.environ.get("KUBERNETES_SERVICE_HOST")
    port = os.environ.get("KUBERNETES_SERVICE_PORT")
    token_path = "/var/run/secrets/kubernetes.io/serviceaccount/token"
    ca_path = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
    
    if host and port and os.path.exists(token_path):
        with open(token_path, "r") as f:
            token = f.read().strip()
        return kopf.ConnectionInfo(
            server=f"https://{host}:{port}",
            token=token,
            ca_path=ca_path
        )
    return kopf.login_via_client(settings=settings, **kwargs)

# ==========================================
# Helper Functions
# ==========================================

def generate_password(length=16):
    """Generate a secure, random alphanumeric password."""
    alphabet = string.ascii_letters + string.digits
    return ''.join(secrets.choice(alphabet) for _ in range(length))

def encode_base64(val):
    """Encode a string to base64."""
    return base64.b64encode(val.encode('utf-8')).decode('utf-8')

def decode_base64(val):
    """Decode a base64 string."""
    return base64.b64decode(val.encode('utf-8')).decode('utf-8')

# ==========================================
# Database Connection Execution Helpers
# ==========================================

def run_mysql_query(host, port, user, password, query):
    """Connect to MySQL and run a single query (autocommitted)."""
    conn = pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        autocommit=True
    )
    try:
        with conn.cursor() as cursor:
            cursor.execute(query)
    finally:
        conn.close()

def run_postgres_query(host, port, user, password, db, query, fetch=False):
    """Connect to Postgres and run a single query (autocommitted)."""
    conn = psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=db
    )
    conn.autocommit = True
    try:
        with conn.cursor() as cursor:
            cursor.execute(query)
            if fetch:
                return cursor.fetchall()
    finally:
        conn.close()

def run_mongodb_action(host, port, admin_user, admin_password, database, action_fn):
    """Connect to MongoDB and execute an action function on the target database."""
    client = MongoClient(
        host=host,
        port=port,
        username=admin_user,
        password=admin_password,
        authSource="admin"
    )
    try:
        db = client[database]
        return action_fn(db)
    finally:
        client.close()

# ==========================================
# DatabaseInstance Reconciliation Helpers
# ==========================================

def reconcile_secret(core_api, name, namespace, db_type, db_user, db_password, db_name, logger):
    secret_name = f"{name}-credentials"
    try:
        secret = core_api.read_namespaced_secret(secret_name, namespace)
        logger.info(f"Secret {secret_name} already exists.")
        user = decode_base64(secret.data.get('username', encode_base64(db_user)))
        password = decode_base64(secret.data.get('password', ''))
        database = decode_base64(secret.data.get('database', encode_base64(db_name)))
        return secret_name, user, password, database
    except k8s.exceptions.ApiException as e:
        if e.status != 404:
            raise e
        
        # Secret does not exist, create it
        password = db_password or generate_password()
        
        secret_data = {
            "username": encode_base64(db_user),
            "password": encode_base64(password),
            "database": encode_base64(db_name)
        }
        
        secret_body = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {
                "name": secret_name,
                "namespace": namespace
            },
            "type": "Opaque",
            "data": secret_data
        }
        
        # Set parent reference for garbage collection
        kopf.adopt(secret_body)
        
        logger.info(f"Creating Secret {secret_name}")
        core_api.create_namespaced_secret(namespace, secret_body)
        return secret_name, db_user, password, db_name

def reconcile_pvc(core_api, name, namespace, storage, storage_class, logger):
    pvc_name = f"{name}-pvc"
    pvc_body = {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {
            "name": pvc_name,
            "namespace": namespace
        },
        "spec": {
            "accessModes": ["ReadWriteOnce"],
            "storageClassName": storage_class,
            "resources": {
                "requests": {
                    "storage": storage
                }
            }
        }
    }
    kopf.adopt(pvc_body)
    
    try:
        core_api.read_namespaced_persistent_volume_claim(pvc_name, namespace)
        logger.info(f"PVC {pvc_name} already exists.")
    except k8s.exceptions.ApiException as e:
        if e.status != 404:
            raise e
        logger.info(f"Creating PVC {pvc_name}")
        core_api.create_namespaced_persistent_volume_claim(namespace, pvc_body)
    return pvc_name

def reconcile_service(core_api, name, namespace, db_type, db_port, logger, tailscale_enabled=False):
    service_name = f"{name}-service"
    metadata = {
        "name": service_name,
        "namespace": namespace
    }
    if tailscale_enabled:
        metadata["annotations"] = {"tailscale.com/expose": "true"}

    service_body = {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": metadata,
        "spec": {
            "ports": [
                {
                    "port": db_port,
                    "targetPort": db_port,
                    "name": "dbport"
                }
            ],
            "selector": {
                "app": name,
                "database-type": db_type
            }
        }
    }
    kopf.adopt(service_body)
    
    try:
        existing_svc = core_api.read_namespaced_service(service_name, namespace)
        existing_annotations = existing_svc.metadata.annotations or {}
        currently_exposed = existing_annotations.get("tailscale.com/expose") == "true"
        if tailscale_enabled and not currently_exposed:
            logger.info(f"Enabling Tailscale exposure on Service {service_name}")
            core_api.patch_namespaced_service(
                service_name, namespace,
                {"metadata": {"annotations": {"tailscale.com/expose": "true"}}}
            )
        elif not tailscale_enabled and "tailscale.com/expose" in existing_annotations:
            logger.info(f"Disabling Tailscale exposure on Service {service_name}")
            core_api.patch_namespaced_service(
                service_name, namespace,
                {"metadata": {"annotations": {"tailscale.com/expose": None}}}
            )
        else:
            logger.info(f"Service {service_name} already exists.")
    except k8s.exceptions.ApiException as e:
        if e.status != 404:
            raise e
        logger.info(f"Creating Service {service_name}")
        core_api.create_namespaced_service(namespace, service_body)
    return service_name

def reconcile_statefulset(apps_api, name, namespace, db_type, db_port, version, secret_name, pvc_name, service_name, logger):
    statefulset_name = f"{name}-db"
    
    # Image configuration based on type and version
    image_map = {
        "mysql": "mysql",
        "postgres": "postgres",
        "mongodb": "mongo"
    }
    default_version_map = {
        "mysql": "8.0",
        "postgres": "15",
        "mongodb": "6.0"
    }
    img_version = version or default_version_map[db_type]
    image_name = f"{image_map[db_type]}:{img_version}"
    
    # Environment variables configuration
    env_vars = []
    if db_type == "mysql":
        env_vars = [
            {"name": "MYSQL_ROOT_PASSWORD", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "password"}}},
            {"name": "MYSQL_USER", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "username"}}},
            {"name": "MYSQL_PASSWORD", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "password"}}},
            {"name": "MYSQL_DATABASE", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "database"}}}
        ]
        volume_mount_path = "/var/lib/mysql"
    elif db_type == "postgres":
        env_vars = [
            {"name": "POSTGRES_USER", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "username"}}},
            {"name": "POSTGRES_PASSWORD", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "password"}}},
            {"name": "POSTGRES_DB", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "database"}}},
            {"name": "PGDATA", "value": "/var/lib/postgresql/data/pgdata"}
        ]
        volume_mount_path = "/var/lib/postgresql/data"
    elif db_type == "mongodb":
        env_vars = [
            {"name": "MONGO_INITDB_ROOT_USERNAME", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "username"}}},
            {"name": "MONGO_INITDB_ROOT_PASSWORD", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "password"}}},
            {"name": "MONGO_INITDB_DATABASE", "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "database"}}}
        ]
        volume_mount_path = "/data/db"

    # StatefulSet spec
    statefulset_body = {
        "apiVersion": "apps/v1",
        "kind": "StatefulSet",
        "metadata": {
            "name": statefulset_name,
            "namespace": namespace
        },
        "spec": {
            "serviceName": service_name,
            "replicas": 1,
            "selector": {
                "matchLabels": {
                    "app": name,
                    "database-type": db_type
                }
            },
            "template": {
                "metadata": {
                    "labels": {
                        "app": name,
                        "database-type": db_type
                    }
                },
                "spec": {
                    "containers": [
                        {
                            "name": "database",
                            "image": image_name,
                            "ports": [
                                {
                                    "containerPort": db_port
                                }
                            ],
                            "env": env_vars,
                            "volumeMounts": [
                                {
                                    "name": "data",
                                    "mountPath": volume_mount_path
                                }
                            ],
                            "livenessProbe": {
                                "tcpSocket": {"port": db_port},
                                "initialDelaySeconds": 30,
                                "periodSeconds": 10
                            },
                            "readinessProbe": {
                                "tcpSocket": {"port": db_port},
                                "initialDelaySeconds": 15,
                                "periodSeconds": 10
                            }
                        }
                    ],
                    "volumes": [
                        {
                            "name": "data",
                            "persistentVolumeClaim": {
                                "claimName": pvc_name
                            }
                        }
                    ]
                }
            }
        }
    }
    kopf.adopt(statefulset_body)
    
    try:
        apps_api.read_namespaced_stateful_set(statefulset_name, namespace)
        logger.info(f"StatefulSet {statefulset_name} already exists. Updating/patching.")
        apps_api.patch_namespaced_stateful_set(statefulset_name, namespace, statefulset_body)
    except k8s.exceptions.ApiException as e:
        if e.status != 404:
            raise e
        logger.info(f"Creating StatefulSet {statefulset_name}")
        apps_api.create_namespaced_stateful_set(namespace, statefulset_body)
    return statefulset_name

# ==========================================
# DatabaseInstance Controller
# ==========================================

@kopf.on.create('db.n3infra.de', 'v1alpha1', 'databaseinstances')
@kopf.on.update('db.n3infra.de', 'v1alpha1', 'databaseinstances')
@kopf.on.resume('db.n3infra.de', 'v1alpha1', 'databaseinstances')
def reconcile_database_instance(spec, name, namespace, patch, logger, **kwargs):
    """Main reconciler function for DatabaseInstance Custom Resources."""
    db_type = spec.get('type')
    storage = spec.get('storage', '1Gi')
    storage_class = spec.get('storageClass', 'local-path')
    db_name = spec.get('dbName', 'app_db')
    db_user = spec.get('user', 'admin')
    db_version = spec.get('version')
    db_password = spec.get('password')
    tailscale_enabled = bool((spec.get('tailscale') or {}).get('enable', False))
    
    if db_type not in ["mysql", "postgres", "mongodb"]:
        raise kopf.PermanentError(f"Unsupported database type: {db_type}")
    
    port_map = {
        "mysql": 3306,
        "postgres": 5432,
        "mongodb": 27017
    }
    db_port = port_map[db_type]
    
    core_api = k8s.CoreV1Api()
    apps_api = k8s.AppsV1Api()
    
    # 1. Reconcile Secret
    secret_name, _, _, _ = reconcile_secret(
        core_api, name, namespace, db_type, db_user, db_password, db_name, logger
    )
    
    # 2. Reconcile PVC
    pvc_name = reconcile_pvc(core_api, name, namespace, storage, storage_class, logger)
    
    # 3. Reconcile Service
    service_name = reconcile_service(
        core_api, name, namespace, db_type, db_port, logger,
        tailscale_enabled=tailscale_enabled
    )
    
    # 4. Reconcile StatefulSet
    statefulset_name = reconcile_statefulset(
        apps_api, name, namespace, db_type, db_port, db_version,
        secret_name, pvc_name, service_name, logger
    )
    
    # 5. Determine initial phase (Pending)
    phase = "Pending"
    try:
        sts = apps_api.read_namespaced_stateful_set(statefulset_name, namespace)
        if sts.status.ready_replicas and sts.status.ready_replicas >= 1:
            phase = "Running"
    except Exception:
        pass
        
    # Update status fields
    patch.status['phase'] = phase
    patch.status['endpoint'] = f"{service_name}.{namespace}.svc.cluster.local:{db_port}"
    patch.status['credentialsSecret'] = secret_name
    
    logger.info(f"DatabaseInstance {name} reconciled. Phase: {phase}")

@kopf.on.event('apps', 'v1', 'statefulsets')
def on_statefulset_event(event, logger, **kwargs):
    """Monitor statefulset replicas and update parent DatabaseInstance phase to Running once replica is ready."""
    obj = event.get('object', {})
    if not obj:
        return
        
    metadata = obj.get('metadata', {})
    owner_references = metadata.get('ownerReferences', [])
    
    # Check if this StatefulSet is owned by a DatabaseInstance resource
    parent_instance_name = None
    for ref in owner_references:
        if ref.get('kind') == 'DatabaseInstance' and ref.get('apiVersion').startswith('db.n3infra.de'):
            parent_instance_name = ref.get('name')
            break
            
    if not parent_instance_name:
        return
        
    namespace = metadata.get('namespace', 'default')
    status = obj.get('status', {})
    ready_replicas = status.get('readyReplicas', 0)
    
    new_phase = "Running" if ready_replicas >= 1 else "Pending"
    
    # Patch parent database status if changed
    custom_api = k8s.CustomObjectsApi()
    try:
        db_obj = custom_api.get_namespaced_custom_object(
            group="db.n3infra.de",
            version="v1alpha1",
            namespace=namespace,
            plural="databaseinstances",
            name=parent_instance_name
        )
        
        current_status = db_obj.get('status', {})
        current_phase = current_status.get('phase')
        
        if current_phase != new_phase:
            logger.info(f"DatabaseInstance {parent_instance_name} child StatefulSet status changed. Updating phase to {new_phase}.")
            status_patch = {
                "status": {
                    "phase": new_phase
                }
            }
            custom_api.patch_namespaced_custom_object_status(
                group="db.n3infra.de",
                version="v1alpha1",
                namespace=namespace,
                plural="databaseinstances",
                name=parent_instance_name,
                body=status_patch
            )
    except k8s.exceptions.ApiException as e:
        if e.status != 404:
            logger.error(f"Failed to update parent DatabaseInstance status for {parent_instance_name}: {e}")

# ==========================================
# Logical Database Controller
# ==========================================

def get_instance_credentials(custom_api, core_api, instance_name, namespace):
    """Retrieve database instance object, endpoint, and root credentials."""
    instance = custom_api.get_namespaced_custom_object(
        group="db.n3infra.de",
        version="v1alpha1",
        namespace=namespace,
        plural="databaseinstances",
        name=instance_name
    )
    
    db_type = instance.get('spec', {}).get('type')
    root_user = instance.get('spec', {}).get('user', 'admin')
    
    secret_name = f"{instance_name}-credentials"
    secret = core_api.read_namespaced_secret(secret_name, namespace)
    root_password = decode_base64(secret.data.get('password'))
    root_db = decode_base64(secret.data.get('database'))
    
    port_map = {"mysql": 3306, "postgres": 5432, "mongodb": 27017}
    db_port = port_map[db_type]
    db_host = f"{instance_name}-service.{namespace}.svc.cluster.local"
    
    return instance, db_type, db_host, db_port, root_user, root_password, root_db


def ensure_instance_owner_reference(meta, patch, instance, logger):
    """Ensure the child CR has an ownerReference pointing to its parent DatabaseInstance."""
    instance_meta = instance.get('metadata', {})
    instance_name = instance_meta.get('name')
    instance_uid = instance_meta.get('uid')
    if not instance_name or not instance_uid:
        return

    existing_refs = list(meta.get('ownerReferences') or [])
    desired_ref = {
        "apiVersion": "db.n3infra.de/v1alpha1",
        "kind": "DatabaseInstance",
        "name": instance_name,
        "uid": instance_uid,
        "controller": True,
        "blockOwnerDeletion": True,
    }

    for ref in existing_refs:
        if (
            ref.get("apiVersion") == desired_ref["apiVersion"]
            and ref.get("kind") == desired_ref["kind"]
            and ref.get("name") == desired_ref["name"]
            and ref.get("uid") == desired_ref["uid"]
            and ref.get("controller") is True
            and ref.get("blockOwnerDeletion") is True
        ):
            return

    new_refs = [
        ref for ref in existing_refs
        if not (ref.get("apiVersion") == "db.n3infra.de/v1alpha1" and ref.get("kind") == "DatabaseInstance")
    ]
    new_refs.append(desired_ref)
    patch.meta['ownerReferences'] = new_refs
    logger.info(f"Linked ownerReference to DatabaseInstance/{instance_name} (uid={instance_uid})")

@kopf.on.create('db.n3infra.de', 'v1alpha1', 'databases')
@kopf.on.update('db.n3infra.de', 'v1alpha1', 'databases')
@kopf.on.resume('db.n3infra.de', 'v1alpha1', 'databases')
def reconcile_logical_database(spec, meta, name, namespace, patch, logger, **kwargs):
    """Reconcile logical databases created inside a DatabaseInstance."""
    instance_name = spec.get('instanceRef', {}).get('name')
    db_name = spec.get('dbName')
    
    if not instance_name or not db_name:
        raise kopf.PermanentError("instanceRef.name and dbName spec parameters are required.")
    
    custom_api = k8s.CustomObjectsApi()
    core_api = k8s.CoreV1Api()
    
    # 1. Fetch parent DatabaseInstance details and root credentials
    try:
        instance, db_type, db_host, db_port, root_user, root_password, root_db = get_instance_credentials(
            custom_api, core_api, instance_name, namespace
        )
    except k8s.exceptions.ApiException as e:
        if e.status == 404:
            raise kopf.TemporaryError(f"DatabaseInstance {instance_name} not ready or not found. Retrying...", delay=15)
        raise e

    ensure_instance_owner_reference(meta, patch, instance, logger)
        
    logger.info(f"Connecting to {db_type} database instance {instance_name} at {db_host}:{db_port}")
    
    # 2. Connect to server and create database schema
    try:
        if db_type == "mysql":
            run_mysql_query(db_host, db_port, "root", root_password, f"CREATE DATABASE IF NOT EXISTS `{db_name}`;")
            logger.info(f"MySQL logical database `{db_name}` ensured.")
        elif db_type == "postgres":
            # PostgreSQL: Connect to default database
            check_query = f"SELECT 1 FROM pg_database WHERE datname='{db_name}'"
            exists = run_postgres_query(db_host, db_port, root_user, root_password, root_db, check_query, fetch=True)
            if not exists:
                run_postgres_query(db_host, db_port, root_user, root_password, root_db, f"CREATE DATABASE {db_name}")
                logger.info(f"PostgreSQL logical database `{db_name}` created.")
            else:
                logger.info(f"PostgreSQL logical database `{db_name}` already exists.")
        elif db_type == "mongodb":
            # MongoDB automatically creates db on document write, insert placeholder
            def init_db(db):
                db["_placeholder"].insert_one({"created_by": "database-operator"})
            run_mongodb_action(db_host, db_port, root_user, root_password, db_name, init_db)
            logger.info(f"MongoDB database `{db_name}` initialized.")
    except Exception as e:
        logger.error(f"Failed to connect and provision logical database {db_name}: {e}")
        raise kopf.TemporaryError(f"Database schema provisioning failed: {e}. Retrying in 15s...", delay=15)
        
    patch.status['phase'] = 'Running'
    patch.status['message'] = f"Database schema {db_name} successfully provisioned."

@kopf.on.delete('db.n3infra.de', 'v1alpha1', 'databases')
def delete_logical_database(spec, name, namespace, logger, **kwargs):
    """Clean up logical database schema inside the instance when the CR is deleted."""
    instance_name = spec.get('instanceRef', {}).get('name')
    db_name = spec.get('dbName')
    
    if not instance_name or not db_name:
        return
        
    custom_api = k8s.CustomObjectsApi()
    core_api = k8s.CoreV1Api()
    
    try:
        instance, db_type, db_host, db_port, root_user, root_password, root_db = get_instance_credentials(
            custom_api, core_api, instance_name, namespace
        )
    except k8s.exceptions.ApiException as e:
        if e.status == 404:
            logger.info(f"Parent DatabaseInstance {instance_name} already deleted or not found. Skipping database drop.")
            return
        raise e

    if instance.get('metadata', {}).get('deletionTimestamp'):
        logger.info(f"Parent DatabaseInstance {instance_name} is terminating. Skipping database drop for `{db_name}`.")
        return
        
    logger.info(f"Deleting/dropping {db_type} database `{db_name}` from instance {instance_name}")
    
    try:
        if db_type == "mysql":
            run_mysql_query(db_host, db_port, "root", root_password, f"DROP DATABASE IF EXISTS `{db_name}`;")
            logger.info(f"MySQL database `{db_name}` dropped.")
        elif db_type == "postgres":
            # Terminate active connections first
            terminate_query = f"""
            SELECT pg_terminate_backend(pg_stat_activity.pid)
            FROM pg_stat_activity
            WHERE pg_stat_activity.datname = '{db_name}' AND pid <> pg_backend_pid();
            """
            try:
                run_postgres_query(db_host, db_port, root_user, root_password, root_db, terminate_query)
            except Exception as conn_err:
                logger.warning(f"Failed to terminate active connections to postgres db {db_name}: {conn_err}")
                
            run_postgres_query(db_host, db_port, root_user, root_password, root_db, f"DROP DATABASE IF EXISTS {db_name}")
            logger.info(f"PostgreSQL database `{db_name}` dropped.")
        elif db_type == "mongodb":
            def drop_db(db):
                db.client.drop_database(db_name)
            run_mongodb_action(db_host, db_port, root_user, root_password, "admin", drop_db)
            logger.info(f"MongoDB database `{db_name}` dropped.")
    except Exception as e:
        logger.error(f"Failed to drop logical database {db_name}: {e}")
        raise kopf.TemporaryError(f"Database drop failed: {e}. Retrying...", delay=15)


# ==========================================
# DatabaseUser Controller
# ==========================================

@kopf.on.create('db.n3infra.de', 'v1alpha1', 'databaseusers')
@kopf.on.update('db.n3infra.de', 'v1alpha1', 'databaseusers')
@kopf.on.resume('db.n3infra.de', 'v1alpha1', 'databaseusers')
def reconcile_database_user(spec, meta, name, namespace, patch, logger, **kwargs):
    """Reconcile database user credentials and permission grants."""
    instance_name = spec.get('instanceRef', {}).get('name')
    username = spec.get('username')
    password_spec = spec.get('password')
    grants = spec.get('grants', [])
    
    if not instance_name or not username:
        raise kopf.PermanentError("instanceRef.name and username spec parameters are required.")
        
    custom_api = k8s.CustomObjectsApi()
    core_api = k8s.CoreV1Api()
    
    # 1. Reconcile Secret containing user credentials
    secret_name = f"{name}-credentials"
    try:
        secret = core_api.read_namespaced_secret(secret_name, namespace)
        logger.info(f"User Secret {secret_name} already exists.")
        password = decode_base64(secret.data.get('password'))
    except k8s.exceptions.ApiException as e:
        if e.status != 404:
            raise e
        # Create new secret
        password = password_spec or generate_password()
        secret_body = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": secret_name, "namespace": namespace},
            "type": "Opaque",
            "data": {
                "username": encode_base64(username),
                "password": encode_base64(password)
            }
        }
        kopf.adopt(secret_body)
        logger.info(f"Creating user credentials secret {secret_name}")
        core_api.create_namespaced_secret(namespace, secret_body)

    # 2. Fetch parent DatabaseInstance details and root credentials
    try:
        instance, db_type, db_host, db_port, root_user, root_password, root_db = get_instance_credentials(
            custom_api, core_api, instance_name, namespace
        )
    except k8s.exceptions.ApiException as e:
        if e.status == 404:
            raise kopf.TemporaryError(f"DatabaseInstance {instance_name} not ready. Retrying in 15s...", delay=15)
        raise e

    ensure_instance_owner_reference(meta, patch, instance, logger)
        
    # 3. Connect to server and create database user account + grants
    try:
        if db_type == "mysql":
            # MySQL user account and grants
            run_mysql_query(db_host, db_port, "root", root_password, 
                            f"CREATE USER IF NOT EXISTS '{username}'@'%' IDENTIFIED BY '{password}';")
            run_mysql_query(db_host, db_port, "root", root_password, 
                            f"ALTER USER '{username}'@'%' IDENTIFIED BY '{password}';")
            
            for grant in grants:
                db_target = grant.get("database")
                privs = ", ".join(grant.get("privileges", ["ALL"]))
                logger.info(f"Granting {privs} on {db_target} to {username}")
                run_mysql_query(db_host, db_port, "root", root_password, 
                                f"GRANT {privs} ON `{db_target}`.* TO '{username}'@'%';")
            run_mysql_query(db_host, db_port, "root", root_password, "FLUSH PRIVILEGES;")
            logger.info(f"MySQL user `{username}` and grants reconciled.")
            
        elif db_type == "postgres":
            # Postgres role and privileges
            exists_query = f"SELECT 1 FROM pg_roles WHERE rolname='{username}'"
            exists = run_postgres_query(db_host, db_port, root_user, root_password, root_db, exists_query, fetch=True)
            if not exists:
                run_postgres_query(db_host, db_port, root_user, root_password, root_db, 
                                   f"CREATE ROLE {username} WITH LOGIN PASSWORD '{password}'")
            else:
                run_postgres_query(db_host, db_port, root_user, root_password, root_db, 
                                   f"ALTER ROLE {username} WITH PASSWORD '{password}'")
                                   
            for grant in grants:
                db_target = grant.get("database")
                logger.info(f"Granting database privileges on {db_target} to {username}")
                run_postgres_query(db_host, db_port, root_user, root_password, root_db, 
                                   f"GRANT ALL PRIVILEGES ON DATABASE {db_target} TO {username}")
                run_postgres_query(db_host, db_port, root_user, root_password, db_target, 
                                   f"GRANT ALL ON SCHEMA public TO {username}")
            logger.info(f"PostgreSQL role `{username}` and grants reconciled.")
            
        elif db_type == "mongodb":
            # MongoDB user scoped to databases
            roles = []
            for grant in grants:
                db_target = grant.get("database")
                privs = grant.get("privileges", ["ALL"])
                role_name = "dbOwner" if "ALL" in privs else "readWrite"
                roles.append({"role": role_name, "db": db_target})
            
            if not roles:
                roles = [{"role": "readWrite", "db": "admin"}]
                
            def manage_mongo_user(db_admin):
                user_info = db_admin.command({"usersInfo": {"user": username, "db": "admin"}})
                if not user_info.get("users"):
                    db_admin.command({"createUser": username, "pwd": password, "roles": roles})
                    logger.info(f"MongoDB user `{username}` created on admin database.")
                else:
                    db_admin.command({"updateUser": username, "pwd": password, "roles": roles})
                    logger.info(f"MongoDB user `{username}` updated.")
            run_mongodb_action(db_host, db_port, root_user, root_password, "admin", manage_mongo_user)
            
    except Exception as e:
        logger.error(f"Failed to connect and provision database account {username}: {e}")
        raise kopf.TemporaryError(f"User provisioning failed: {e}. Retrying in 15s...", delay=15)
        
    patch.status['phase'] = 'Running'
    patch.status['credentialsSecret'] = secret_name
    patch.status['message'] = f"Database account {username} successfully created."

@kopf.on.delete('db.n3infra.de', 'v1alpha1', 'databaseusers')
def delete_database_user(spec, name, namespace, logger, **kwargs):
    """Clean up database user account inside the instance when the CR is deleted."""
    instance_name = spec.get('instanceRef', {}).get('name')
    username = spec.get('username')
    
    if not instance_name or not username:
        return
        
    custom_api = k8s.CustomObjectsApi()
    core_api = k8s.CoreV1Api()
    
    try:
        instance, db_type, db_host, db_port, root_user, root_password, root_db = get_instance_credentials(
            custom_api, core_api, instance_name, namespace
        )
    except k8s.exceptions.ApiException as e:
        if e.status == 404:
            logger.info(f"Parent DatabaseInstance {instance_name} already deleted or not found. Skipping user drop.")
            return
        raise e

    if instance.get('metadata', {}).get('deletionTimestamp'):
        logger.info(f"Parent DatabaseInstance {instance_name} is terminating. Skipping user drop for `{username}`.")
        return
        
    logger.info(f"Deleting/dropping {db_type} database user `{username}` from instance {instance_name}")
    
    try:
        if db_type == "mysql":
            run_mysql_query(db_host, db_port, "root", root_password, f"DROP USER IF EXISTS '{username}'@'%';")
            logger.info(f"MySQL user `{username}` dropped.")
        elif db_type == "postgres":
            # Revoke privileges from all granted databases first to avoid role drop dependency blocks
            grants = spec.get('grants', [])
            for grant in grants:
                db_target = grant.get("database")
                try:
                    run_postgres_query(db_host, db_port, root_user, root_password, db_target,
                                       f"REVOKE ALL ON SCHEMA public FROM {username}")
                    run_postgres_query(db_host, db_port, root_user, root_password, db_target,
                                       f"DROP OWNED BY {username}")
                except Exception as grant_err:
                    logger.warning(f"Could not revoke schema privileges for {username} in {db_target}: {grant_err}")
                
                try:
                    run_postgres_query(db_host, db_port, root_user, root_password, root_db,
                                       f"REVOKE ALL PRIVILEGES ON DATABASE {db_target} FROM {username}")
                except Exception as db_err:
                    logger.warning(f"Could not revoke database privileges for {username} on {db_target}: {db_err}")
            
            run_postgres_query(db_host, db_port, root_user, root_password, root_db, f"DROP ROLE IF EXISTS {username}")
            logger.info(f"PostgreSQL role `{username}` dropped.")
        elif db_type == "mongodb":
            def drop_mongo_user(db_admin):
                db_admin.command("dropUser", username)
            try:
                run_mongodb_action(db_host, db_port, root_user, root_password, "admin", drop_mongo_user)
                logger.info(f"MongoDB user `{username}` dropped.")
            except Exception as mongo_err:
                if "UserNotFound" in str(mongo_err):
                    logger.info(f"MongoDB user `{username}` already not found.")
                else:
                    raise mongo_err
    except Exception as e:
        logger.error(f"Failed to drop database user {username}: {e}")
        raise kopf.TemporaryError(f"User drop failed: {e}. Retrying...", delay=15)



# ==========================================
# Database Backup Scheduler Controller
# ==========================================

def reconcile_backup_pvc(core_api, name, namespace, storage, storage_class, logger):
    pvc_name = f"{name}-backup-pvc"
    pvc_body = {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {
            "name": pvc_name,
            "namespace": namespace
        },
        "spec": {
            "accessModes": ["ReadWriteOnce"],
            "storageClassName": storage_class,
            "resources": {
                "requests": {
                    "storage": storage
                }
            }
        }
    }
    kopf.adopt(pvc_body)
    try:
        core_api.read_namespaced_persistent_volume_claim(pvc_name, namespace)
        logger.info(f"Backup PVC {pvc_name} already exists.")
    except k8s.exceptions.ApiException as e:
        if e.status != 404:
            raise e
        logger.info(f"Creating Backup PVC {pvc_name}")
        core_api.create_namespaced_persistent_volume_claim(namespace, pvc_body)
    return pvc_name

def build_s3_uploader_container(s3_config):
    """Build the S3 uploader container spec using the default AWS credential chain (Pod Identity, IRSA, or Secret)."""
    bucket = s3_config.get('bucket')
    if not bucket:
        raise kopf.PermanentError("spec.s3.bucket is required when spec.s3 is configured.")

    prefix = s3_config.get('prefix', '')
    endpoint = s3_config.get('endpoint', '')
    region = s3_config.get('region')
    uploader_image = s3_config.get('uploaderImage', 'amazon/aws-cli:2.17.0')
    credentials_ref = s3_config.get('credentialsSecretRef')

    env_vars = [
        {"name": "S3_BUCKET", "value": bucket},
        {"name": "S3_PREFIX", "value": prefix},
        {"name": "S3_ENDPOINT", "value": endpoint},
    ]

    if region:
        env_vars.append({"name": "AWS_DEFAULT_REGION", "value": region})
        env_vars.append({"name": "AWS_REGION", "value": region})

    if credentials_ref:
        ref_name = credentials_ref.get('name')
        if not ref_name:
            raise kopf.PermanentError("spec.s3.credentialsSecretRef.name is required when credentialsSecretRef is set.")
        access_key_key = credentials_ref.get('accessKeyKey', 'AWS_ACCESS_KEY_ID')
        secret_key_key = credentials_ref.get('secretKeyKey', 'AWS_SECRET_ACCESS_KEY')
        session_token_key = credentials_ref.get('sessionTokenKey')

        env_vars.append({
            "name": "AWS_ACCESS_KEY_ID",
            "valueFrom": {"secretKeyRef": {"name": ref_name, "key": access_key_key}}
        })
        env_vars.append({
            "name": "AWS_SECRET_ACCESS_KEY",
            "valueFrom": {"secretKeyRef": {"name": ref_name, "key": secret_key_key}}
        })
        if session_token_key:
            env_vars.append({
                "name": "AWS_SESSION_TOKEN",
                "valueFrom": {"secretKeyRef": {"name": ref_name, "key": session_token_key}}
            })

    upload_script = """set -eu
BACKUP_FILE=$(cat /backups/.latest_backup)
if [ -z "${BACKUP_FILE}" ] || [ ! -f "${BACKUP_FILE}" ]; then
  echo "Backup file not found: ${BACKUP_FILE}" >&2
  exit 1
fi
FILE_NAME=$(basename "${BACKUP_FILE}")
TRIMMED_PREFIX=$(printf '%s' "${S3_PREFIX}" | sed 's:^/*::; s:/*$::')
if [ -n "${TRIMMED_PREFIX}" ]; then
  S3_URI="s3://${S3_BUCKET}/${TRIMMED_PREFIX}/${FILE_NAME}"
else
  S3_URI="s3://${S3_BUCKET}/${FILE_NAME}"
fi
if [ -n "${S3_ENDPOINT}" ]; then
  aws --endpoint-url "${S3_ENDPOINT}" s3 cp "${BACKUP_FILE}" "${S3_URI}"
else
  aws s3 cp "${BACKUP_FILE}" "${S3_URI}"
fi
echo "Backup uploaded successfully to: ${S3_URI}"
"""

    return {
        "name": "s3-uploader",
        "image": uploader_image,
        "command": ["/bin/sh", "-c", upload_script],
        "env": env_vars,
        "volumeMounts": [
            {
                "name": "backups-volume",
                "mountPath": "/backups",
                "readOnly": True
            }
        ]
    }

def reconcile_backup_cronjob(
    batch_api,
    name,
    namespace,
    db_type,
    db_host,
    secret_name,
    pvc_name,
    schedule,
    database_name,
    keep,
    logger,
    service_account_name=None,
    s3_config=None
):
    cron_name = f"{name}-backup-cron"
    
    # Image selection
    image_map = {
        "mysql": "mysql:8.0",
        "postgres": "postgres:15",
        "mongodb": "mongo:6.0"
    }
    image_name = image_map[db_type]
    
    # Define environment variables
    env_vars = [
        {"name": "DB_HOST", "value": db_host},
        {"name": "DATABASE_NAME", "value": database_name or ""},
        {"name": "KEEP_COUNT", "value": str(keep)}
    ]
    
    if db_type == "mysql":
        env_vars.append({
            "name": "DB_PASSWORD",
            "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "password"}}
        })
        script_cmd = """set -eu
export MYSQL_PWD="${DB_PASSWORD}"
TIMESTAMP=$(date +%Y%m%d%H%M%S)
if [ -z "${DATABASE_NAME}" ]; then
  BACKUP_FILE="/backups/backup-all-${TIMESTAMP}.sql"
  mysqldump -h "${DB_HOST}" -u root --all-databases > "${BACKUP_FILE}"
else
  BACKUP_FILE="/backups/backup-${DATABASE_NAME}-${TIMESTAMP}.sql"
  mysqldump -h "${DB_HOST}" -u root "${DATABASE_NAME}" > "${BACKUP_FILE}"
fi
printf '%s\\n' "${BACKUP_FILE}" > /backups/.latest_backup
echo "Backup completed successfully: ${BACKUP_FILE}"
(ls -tp /backups/backup-*.sql 2>/dev/null | grep -v '/$' | tail -n +$((KEEP_COUNT + 1)) | xargs -I {} rm -f -- {}) || true
"""
    elif db_type == "postgres":
        env_vars.append({
            "name": "DB_USER",
            "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "username"}}
        })
        env_vars.append({
            "name": "DB_PASSWORD",
            "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "password"}}
        })
        script_cmd = """set -eu
export PGPASSWORD="${DB_PASSWORD}"
TIMESTAMP=$(date +%Y%m%d%H%M%S)
if [ -z "${DATABASE_NAME}" ]; then
  BACKUP_FILE="/backups/backup-all-${TIMESTAMP}.sql"
  pg_dumpall -h "${DB_HOST}" -U "${DB_USER}" > "${BACKUP_FILE}"
else
  BACKUP_FILE="/backups/backup-${DATABASE_NAME}-${TIMESTAMP}.sql"
  pg_dump -h "${DB_HOST}" -U "${DB_USER}" -d "${DATABASE_NAME}" > "${BACKUP_FILE}"
fi
printf '%s\\n' "${BACKUP_FILE}" > /backups/.latest_backup
echo "Backup completed successfully: ${BACKUP_FILE}"
(ls -tp /backups/backup-*.sql 2>/dev/null | grep -v '/$' | tail -n +$((KEEP_COUNT + 1)) | xargs -I {} rm -f -- {}) || true
"""
    elif db_type == "mongodb":
        env_vars.append({
            "name": "DB_USER",
            "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "username"}}
        })
        env_vars.append({
            "name": "DB_PASSWORD",
            "valueFrom": {"secretKeyRef": {"name": secret_name, "key": "password"}}
        })
        script_cmd = """set -eu
TIMESTAMP=$(date +%Y%m%d%H%M%S)
if [ -z "${DATABASE_NAME}" ]; then
  BACKUP_FILE="/backups/backup-all-${TIMESTAMP}.gz"
  mongodump --host "${DB_HOST}" -u "${DB_USER}" -p "${DB_PASSWORD}" --authenticationDatabase admin --archive="${BACKUP_FILE}" --gzip
else
  BACKUP_FILE="/backups/backup-${DATABASE_NAME}-${TIMESTAMP}.gz"
  mongodump --host "${DB_HOST}" -u "${DB_USER}" -p "${DB_PASSWORD}" --authenticationDatabase admin -d "${DATABASE_NAME}" --archive="${BACKUP_FILE}" --gzip
fi
printf '%s\\n' "${BACKUP_FILE}" > /backups/.latest_backup
echo "Backup completed successfully: ${BACKUP_FILE}"
(ls -tp /backups/backup-*.gz 2>/dev/null | grep -v '/$' | tail -n +$((KEEP_COUNT + 1)) | xargs -I {} rm -f -- {}) || true
"""

    backup_container = {
        "name": "backup-worker",
        "image": image_name,
        "command": ["/bin/sh", "-c", script_cmd],
        "env": env_vars,
        "volumeMounts": [
            {
                "name": "backups-volume",
                "mountPath": "/backups"
            }
        ]
    }

    pod_spec = {
        "restartPolicy": "OnFailure",
        "volumes": [
            {
                "name": "backups-volume",
                "persistentVolumeClaim": {
                    "claimName": pvc_name
                }
            }
        ]
    }

    if service_account_name:
        pod_spec["serviceAccountName"] = service_account_name

    if s3_config:
        pod_spec["initContainers"] = [backup_container]
        pod_spec["containers"] = [build_s3_uploader_container(s3_config)]
    else:
        pod_spec["containers"] = [backup_container]

    cron_body = {
        "apiVersion": "batch/v1",
        "kind": "CronJob",
        "metadata": {
            "name": cron_name,
            "namespace": namespace
        },
        "spec": {
            "schedule": schedule,
            "concurrencyPolicy": "Forbid",
            "jobTemplate": {
                "spec": {
                    "template": {
                        "spec": pod_spec
                    }
                }
            }
        }
    }
    kopf.adopt(cron_body)
    
    try:
        existing_cron = batch_api.read_namespaced_cron_job(cron_name, namespace)
        logger.info(f"CronJob {cron_name} already exists. Replacing.")
        cron_body["metadata"]["resourceVersion"] = existing_cron.metadata.resource_version
        batch_api.replace_namespaced_cron_job(cron_name, namespace, cron_body)
    except k8s.exceptions.ApiException as e:
        if e.status != 404:
            raise e
        logger.info(f"Creating CronJob {cron_name}")
        batch_api.create_namespaced_cron_job(namespace, cron_body)
    return cron_name

@kopf.on.create('db.n3infra.de', 'v1alpha1', 'backupschedules')
@kopf.on.update('db.n3infra.de', 'v1alpha1', 'backupschedules')
@kopf.on.resume('db.n3infra.de', 'v1alpha1', 'backupschedules')
def reconcile_backup_schedule(spec, name, namespace, patch, logger, **kwargs):
    """Reconcile database backup schedules."""
    instance_name = spec.get('instanceRef', {}).get('name')
    schedule = spec.get('schedule')
    database_name = spec.get('database')
    storage = spec.get('storage', '1Gi')
    storage_class = spec.get('storageClass', 'local-path')
    keep = spec.get('keep', 7)
    service_account_name = spec.get('serviceAccountName')
    s3_config = spec.get('s3')
    
    if not instance_name or not schedule:
        raise kopf.PermanentError("instanceRef.name and schedule spec parameters are required.")
        
    custom_api = k8s.CustomObjectsApi()
    core_api = k8s.CoreV1Api()
    batch_api = k8s.BatchV1Api()
    
    # 1. Fetch parent DatabaseInstance details to verify it exists and is ready
    try:
        instance = custom_api.get_namespaced_custom_object(
            group="db.n3infra.de",
            version="v1alpha1",
            namespace=namespace,
            plural="databaseinstances",
            name=instance_name
        )
    except k8s.exceptions.ApiException as e:
        if e.status == 404:
            raise kopf.TemporaryError(f"DatabaseInstance {instance_name} not found. Retrying...", delay=15)
        raise e
        
    instance_phase = instance.get('status', {}).get('phase', 'Pending')
    if instance_phase != "Running":
        raise kopf.TemporaryError(f"DatabaseInstance {instance_name} is in phase {instance_phase}, not Running. Retrying...", delay=15)
        
    db_type = instance.get('spec', {}).get('type')
    secret_name = f"{instance_name}-credentials"
    db_host = f"{instance_name}-service.{namespace}.svc.cluster.local"
    
    # 2. Reconcile PVC
    pvc_name = reconcile_backup_pvc(core_api, name, namespace, storage, storage_class, logger)
    
    # 3. Reconcile CronJob
    cron_name = reconcile_backup_cronjob(
        batch_api,
        name,
        namespace,
        db_type,
        db_host,
        secret_name,
        pvc_name,
        schedule,
        database_name,
        keep,
        logger,
        service_account_name=service_account_name,
        s3_config=s3_config
    )
    
    patch.status['phase'] = 'Running'
    if s3_config:
        patch.status['message'] = f"BackupSchedule reconciled successfully. CronJob: {cron_name} (S3 bucket: {s3_config.get('bucket')})"
    else:
        patch.status['message'] = f"BackupSchedule reconciled successfully. CronJob: {cron_name}"

