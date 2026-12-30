# DB-Operator

A Kubernetes Operator built with **Kopf** and **Python** to manage multi-tenant database instances (MySQL, PostgreSQL, and MongoDB) along with dynamic logical schemas, database user accounts, permissions, and automated backups.

---

## Features

1. **Bootstrap-in-One-Go**: Initialize a `DatabaseInstance` (MySQL, Postgres, Mongo) with a default database and user during container startup.
2. **Dynamic Multi-DB Provisioning**: Create additional logical `Database` schemas inside any running database instance.
3. **User Access & Grants Management**: Declare `DatabaseUser` accounts with custom privilege grants on specific logical databases. The operator automatically generates credentials secrets and configures database permissions.
4. **Lifecycle Hooks & Cleanup**: Deleting logical resources (`Database`, `DatabaseUser`) drops them inside the database engine. Deleting an instance or user cleans up Kubernetes-native resources (StatefulSets, PVCs, Secrets) via Owner References.
5. **Database Backups**: Schedule automated compressed backups using `BackupSchedule` custom resources. Backups are stored on persistent volumes and rotated according to retention policies.

---

## Custom Resource Definitions (CRDs)

The operator manages four CRDs under the API group `db.n3infra.de/v1alpha1`:

### 1. `DatabaseInstance` (Kind: `DatabaseInstance`, short: `dbi`)
Configures the stateful database engine instance (specifying type, storage size, storage class, and root bootstrap variables).
```yaml
apiVersion: db.n3infra.de/v1alpha1
kind: DatabaseInstance
metadata:
  name: mysql-server
spec:
  type: mysql                  # mysql | postgres | mongodb
  storage: 1Gi
  storageClass: local-path
  dbName: defaultdb            # Bootstrap database
  user: defaultuser            # Bootstrap user
  tailscale:
    enable: false              # Optional: expose Service via Tailscale Operator
```

### 2. `Database` (Kind: `Database`, short: `db`)
Represents an additional logical database schema created dynamically inside a running instance.
```yaml
apiVersion: db.n3infra.de/v1alpha1
kind: Database
metadata:
  name: mysql-db-alpha
spec:
  instanceRef:
    name: mysql-server
  dbName: db_alpha
```

### 3. `DatabaseUser` (Kind: `DatabaseUser`, short: `dbu`)
Represents an additional database account with a set of permissions mapped to logical databases. The operator auto-generates a secure 16-character password saved to a `<resource-name>-credentials` Secret.
```yaml
apiVersion: db.n3infra.de/v1alpha1
kind: DatabaseUser
metadata:
  name: mysql-user-app
spec:
  instanceRef:
    name: mysql-server
  username: app_user
  grants:
    - database: db_alpha
      privileges: ["ALL"]
```

### 4. `BackupSchedule` (Kind: `BackupSchedule`, short: `bks`)
Schedules automated backups using a native Kubernetes `CronJob`. Backups are compressed (`.sql` or `.gz`) and saved to a dedicated PVC. Older backups are automatically rotated. Optionally, each backup can also be uploaded to an S3 or S3-compatible endpoint via an `s3-uploader` container (running after the database dump `initContainer`) using the standard AWS credential chain — supporting **EKS Pod Identity**, **IRSA**, EC2 instance profiles, or static credentials via a Kubernetes `Secret`.
```yaml
apiVersion: db.n3infra.de/v1alpha1
kind: BackupSchedule
metadata:
  name: mysql-backup-sched
spec:
  instanceRef:
    name: mysql-server
  schedule: "0 2 * * *"         # Daily at 2 AM
  database: "db_alpha"          # Optional, defaults to entire instance
  storage: "1Gi"
  keep: 7                       # Number of historical backups to retain
  serviceAccountName: backup-sa # Optional, e.g. for EKS Pod Identity or IRSA
  s3:                           # Optional S3 upload configuration
    bucket: "my-db-backups"
    prefix: "mysql/prod"        # Optional key prefix
    region: "eu-central-1"      # Optional AWS region
    # endpoint: "https://s3.example.com"  # Optional custom S3-compatible endpoint
    # uploaderImage: "amazon/aws-cli:2.17.0" # Optional uploader image override
    # credentialsSecretRef:     # Optional, for static keys instead of Pod Identity / IRSA
    #   name: s3-credentials
    #   accessKeyKey: AWS_ACCESS_KEY_ID
    #   secretKeyKey: AWS_SECRET_ACCESS_KEY
    #   sessionTokenKey: AWS_SESSION_TOKEN
```

---

## Build & Deploy

### Prerequisites
* Kubernetes cluster (e.g. K3s)
* Docker
* `kubectl`

### 1. Apply the CRDs
```bash
kubectl apply -f crd.yaml
kubectl apply -f crd-database.yaml
kubectl apply -f crd-user.yaml
kubectl apply -f crd-backup.yaml
```

### 2. Build the Docker Image
```bash
make build-image
```

### 3. Deploy the Operator
Apply the operator ServiceAccount, ClusterRole, ClusterRoleBinding, and Deployment manifest:
```bash
kubectl apply -f operator-deploy.yaml
```

### 4. Deploy via Helm
Alternatively, install the operator using the Helm chart (published as an OCI package to GHCR):
```bash
# Install directly from GHCR OCI registry
helm install db-operator oci://ghcr.io/sevenlive/charts/db-operator --version <version>

# Or install from the local repository
helm install db-operator ./charts/db-operator
```

---

## Releases & CI/CD

Releases are automated via GitHub Actions (`.github/workflows/release.yml`).
Trigger a release by pushing a semver tag:
```bash
git tag v0.1.0
git push origin v0.1.0
```
or trigger the workflow manually via **Actions > Release > Run workflow**.

The workflow will:
1. Build and push multi-architecture container images (`linux/amd64`, `linux/arm64`) to `ghcr.io/sevenlive/db-operator`.
2. Package and publish the Helm chart to `oci://ghcr.io/sevenlive/charts/db-operator`.
3. Create a GitHub Release with changelog notes and the Helm Chart archive attached.

---

## Cleanup and Garbage Collection

* Deleting a `Database` custom resource drops the schema inside the database engine.
* Deleting a `DatabaseUser` custom resource drops the user account inside the database engine and deletes the Kubernetes credentials Secret.
* Deleting a `BackupSchedule` custom resource deletes the associated `CronJob` and `PersistentVolumeClaim`.
* Deleting a `DatabaseInstance` custom resource cleans up the StatefulSet, Service, PVC, and credentials Secret.
