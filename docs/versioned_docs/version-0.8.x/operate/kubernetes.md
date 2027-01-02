---
description: ArkFlow documentation page.
---

# Kubernetes Deployment Guide

This document describes how to deploy ArkFlow in a Kubernetes cluster.

For most installations the [Helm chart](./helm.md) is the recommended path —
it renders the manifests below with safe defaults already wired in. Use this
page when you need to understand or hand-manage the individual objects the
chart generates.

## What runs in the cluster (and what doesn't)

One Deployment per engine node, one ConfigMap per node's config, one Service
for the health/API listener — ArkFlow's Kubernetes story is deliberately
boring: the engine is a single static binary, so the manifests wrap a
process, not a cluster of special-purpose roles. Statefulness is the one
part Kubernetes cannot default for you: WAL, state, and checkpoint paths
must live on a PersistentVolume (or an S3 object store), or every pod
restart starts cold.

## Prerequisites

- Kubernetes cluster (version >= 1.27)
- kubectl command-line tool
- Built ArkFlow Docker image

## Deployment Configuration

### ConfigMap

First, create a ConfigMap to store the ArkFlow configuration file:

```yaml validate=foreign reason="Kubernetes manifest"
apiVersion: v1
kind: ConfigMap
metadata:
  name: arkflow-config
data:
  config.yaml: |
    # Place your ArkFlow configuration here
    # The HTTP server (health + control API) must bind to an address
    # reachable by kubelet probes, e.g. 0.0.0.0:8080:
    # health_check:
    #   address: "0.0.0.0:8080"
```

### Deployment

```yaml validate=foreign reason="Kubernetes manifest"
apiVersion: apps/v1
kind: Deployment
metadata:
  name: arkflow
  labels:
    app: arkflow
spec:
  replicas: 1
  selector:
    matchLabels:
      app: arkflow
  template:
    metadata:
      labels:
        app: arkflow
    spec:
      containers:
      - name: arkflow
        image: arkflow:latest  # Replace with your image address
        ports:
        - containerPort: 8080
          name: http
        env:
        - name: RUST_LOG
          value: "info"
        resources:
          requests:
            cpu: "100m"
            memory: "128Mi"
          limits:
            cpu: "500m"
            memory: "512Mi"
        livenessProbe:
          httpGet:
            path: /health
            port: http
          initialDelaySeconds: 30
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /readiness
            port: http
          initialDelaySeconds: 5
          periodSeconds: 5
        volumeMounts:
        - name: config
          mountPath: /app/etc
          readOnly: true
      volumes:
      - name: config
        configMap:
          name: arkflow-config
```

### Service

```yaml validate=foreign reason="Kubernetes manifest"
apiVersion: v1
kind: Service
metadata:
  name: arkflow
spec:
  selector:
    app: arkflow
  ports:
  - port: 8080
    targetPort: 8080
  type: ClusterIP  # Can be changed to NodePort or LoadBalancer as needed
```

## Deployment Steps

1. Create Configuration Files

```bash
# Create namespace (optional)
kubectl create namespace arkflow

# Apply ConfigMap
kubectl apply -f configmap.yaml
```

2. Deploy Application

```bash
# Deploy Deployment
kubectl apply -f deployment.yaml

# Deploy Service
kubectl apply -f service.yaml
```

3. Verify Deployment

```bash
# Check Pod status
kubectl get pods -l app=arkflow

# Check service status
kubectl get svc arkflow
```

## Configuration Details

- **Image Configuration**: In the Deployment configuration, replace `image: arkflow:latest` with your actual image address
- **Environment Variables**: Environment variables can be configured through the env field; the manifest sets `RUST_LOG=info`, which the engine (and `arkflow-server`) honor as a filter override on top of `logging.level`
- **Port Configuration**: Service exposes port 8080 by default (the ArkFlow HTTP server default). Make sure `health_check.address` binds to `0.0.0.0:8080` so kubelet probes can reach it.
- **Configuration File**: Mounted to the container's /app/etc directory via ConfigMap
- **Resource Limits**: Default resource requests and limits are set to prevent resource contention
- **Health Checks**: Liveness and readiness probes are configured to ensure proper application health monitoring

## Important Notes

1. Ensure the configuration file format in ConfigMap is correct
2. Adjust the number of replicas according to actual needs
3. Choose appropriate Service type based on your environment
4. Adjust resource limits according to your application's actual resource consumption
5. Modify health check endpoints to match your application's actual health check endpoints

## Persistent Storage (Optional)

If your ArkFlow deployment requires persistent storage, you can add a PersistentVolumeClaim:

```yaml validate=foreign reason="Kubernetes manifest"
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: arkflow-data
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: 1Gi
```

Then update your Deployment to use this PVC:

```yaml validate=foreign reason="Kubernetes manifest fragment"
# Add to the volumes section
volumes:
- name: data
  persistentVolumeClaim:
    claimName: arkflow-data

# Add to the volumeMounts section of your container
volumeMounts:
- name: data
  mountPath: /app/data
```

## Three Kubernetes incidents (and their fixes)

**1. Pod CrashLoopBackOff with `port is already in use`.**
The ConfigMap hard-codes a listen port that the Service or another container
in the pod already binds (or two replicas of a stream whose input binds the
same fixed address). Streams with fixed listen addresses (HTTP input) need
one replica per address — scale via Kafka partitions instead.

**2. After a node drain, the pipeline lost its windows/state.**
EmptyDir (or no volume at all) for the durable paths. Mount a PVC and point
`durability.path`, `state.root`, and `checkpoint.object_store_uri` at it —
or use the S3 WAL backend so the pod's disk is not load-bearing at all
(see [Persistent Storage](#persistent-storage-optional) below).

**3. Readiness probe fails while the pod logs look healthy.**
The default manifests probe the observability listener (`/ready` on the
dedicated listener) — if the config disabled `health_check` or moved
`observability.ready_path`, the probe probes a dead port. Align the probe
path with the config's `health_check.observability` block, or re-enable the
listener.

## Troubleshooting

If the service fails to run properly after deployment, you can check the issues using these commands:

```bash
# View Pod logs
kubectl logs -l app=arkflow

# View detailed Pod information
kubectl describe pod -l app=arkflow
```
