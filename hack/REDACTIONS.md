# Redactions in recorded results

On 2026-12-13, internal cluster names, GCP project IDs, GKE node names and the local account name in the notes and recorded results under this directory and in `docs/` were replaced with neutral labels. The measurements and outcomes are unchanged; only the names differ. The placeholders are:

- `the production cluster`: the internal production cluster, in prose.
- `namespace first`: the model test case that was named after that cluster (`teardown, namespace first`, `TestModelTeardown/namespace first: ...`); in Go test names and file names spaces are underscores (`namespace_first`).
- `<gcp-project>`: the GCP project ID (also inside kube context names and registry paths).
- `<gke-node-a>`, `<gke-node-b>`, `<gke-node-c>`: the three GKE nodes of the disposable measurement clusters, one label per distinct node name.
- `<user>`: the local account name in recorded paths (`/home/<user>`) and file listings.
