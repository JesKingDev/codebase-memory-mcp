/*
 * pass_catalog.h — predump_catalog: ingest <repo_root>/catalog-info.yaml
 * (Backstage software-catalog descriptor) into the project's graph store.
 *
 * PURE-RULE ONLY (task 2 of the catalog-ingestion plan): ref names are
 * canonicalized via cbm_resource_canon_name() alone. No resources.yaml
 * alias-table lookup — that reconciliation is a deliberately deferred
 * follow-up (see canon_resource.h's scope note).
 *
 * Also deferred: `tkww.com/data-reads` / `data-writes` block-scalar
 * annotations (the underlying cbm_yaml_parse cannot parse block scalars),
 * and `component:` refs (dependency on another catalog Component — v2).
 *
 * Node/edge contract:
 *   Resource node:        qualified_name = "__resource__" + canon
 *   API node:              qualified_name = "__api__" + canon
 *   CatalogComponent node: qualified_name = "__component__" + project
 *   Edge type ∈ {DECLARES_PROVIDES, DECLARES_CONSUMES, DEPENDS_ON}
 *   Edge/node properties_json always carries "source":"catalog".
 */
#ifndef CBM_PASS_CATALOG_H
#define CBM_PASS_CATALOG_H

#include "pipeline/pipeline_internal.h"

/* Ingest <ctx->repo_path>/catalog-info.yaml into the project store named by
 * ctx->project_name. No-op (not an error) when the file is absent. */
void cbm_pass_catalog(cbm_pipeline_ctx_t *ctx);

/* Testable seam: run the pass directly against an explicit project name and
 * catalog-info.yaml path, bypassing the pipeline ctx entirely. Opens the
 * project's store via cbm_store_open(project) (same resolution the real
 * pipeline path uses), so tests drive it by pointing CBM_CACHE_DIR at a
 * temp dir the way tests/test_cross_repo.c does.
 *
 * Returns 0 on success — including when catalog_path does not exist, which
 * is a deliberate no-op, not a failure. Returns -1 on a hard failure (store
 * open failure, unreadable file that does exist, allocation failure). */
int cbm_pass_catalog_run_path(const char *project, const char *catalog_path);

#endif /* CBM_PASS_CATALOG_H */
