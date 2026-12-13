# ATLAS Baseline Implementations

This repository contains the baseline implementations used in the evaluation of ATLAS. We release these sources to make our comparison setup and implementation-level adaptations transparent.

## Included Systems

- `crest/`: CREST
- `ford/`: FORD
- `hdtx/`: HDTX
- `motor/`: Motor

The code is derived from the corresponding publicly available implementations. We retain each system's original transaction protocol and workload semantics, while applying the portability and measurement changes needed for our evaluation platform.

## Platform Adaptations

The implementations include minor portability changes for our Ubuntu 22.04 and ConnectX-6 environment. In particular, HDTX uses its existing client-side commit mode because RDMA-Core no longer supports Cross-Channel, while CREST implements masked CAS through mlx5 direct verbs.

The repository also includes the scripts and configuration files used to run the evaluated workloads. Cluster-specific addresses, device selection, and deployment paths may need to be adapted to the target environment.