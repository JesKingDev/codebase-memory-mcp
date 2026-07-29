/*
 * test_catalog.c — predump_catalog: ingesting catalog-info.yaml into the
 * graph store. Covers the multi-document splitter (the fragile part, per
 * task-2-brief.md) and the Resource/API/DEPENDS_ON/DECLARES_* node+edge
 * contract, PURE-RULE canonicalization only (no resources.yaml alias table).
 */
#include "test_framework.h"
#include "test_helpers.h"

#include "foundation/compat.h"
#include "pipeline/pass_catalog.h"
#include "pipeline/pipeline.h"
#include "store/store.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── Fixture: isolated CBM_CACHE_DIR + a catalog-info.yaml on disk ──────── */

typedef struct {
    char cache[256];
    char *saved_cache;
    char project[64];
    char catalog_path[300];
} catalog_fixture_t;

static bool catalog_fixture_begin_named(catalog_fixture_t *fx, const char *project,
                                        const char *yaml) {
    memset(fx, 0, sizeof(*fx));
    const char *saved = getenv("CBM_CACHE_DIR");
    if (saved) {
        fx->saved_cache = strdup(saved);
        if (!fx->saved_cache) {
            return false;
        }
    }
    snprintf(fx->cache, sizeof(fx->cache), "/tmp/cbm-catalog-XXXXXX");
    if (!cbm_mkdtemp(fx->cache) || cbm_setenv("CBM_CACHE_DIR", fx->cache, 1) != 0) {
        return false;
    }
    snprintf(fx->project, sizeof(fx->project), "%s", project);
    snprintf(fx->catalog_path, sizeof(fx->catalog_path), "%s/catalog-info.yaml", fx->cache);

    if (yaml) {
        FILE *f = fopen(fx->catalog_path, "wb");
        if (!f) {
            return false;
        }
        size_t len = strlen(yaml);
        bool ok = fwrite(yaml, 1, len, f) == len;
        fclose(f);
        if (!ok) {
            return false;
        }
    }
    return true;
}

static bool catalog_fixture_begin(catalog_fixture_t *fx, const char *yaml) {
    return catalog_fixture_begin_named(fx, "catalog-test-proj", yaml);
}

static void catalog_fixture_end(catalog_fixture_t *fx) {
    if (fx->saved_cache) {
        (void)cbm_setenv("CBM_CACHE_DIR", fx->saved_cache, 1);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    if (fx->cache[0]) {
        th_rmtree(fx->cache);
    }
    free(fx->saved_cache);
    memset(fx, 0, sizeof(*fx));
}

/* 1 if a node with (label, qualified_name) exists in the project's store, 0
 * if not found, -1 on a store error. */
static int catalog_count_nodes(catalog_fixture_t *fx, const char *label, const char *qn) {
    cbm_store_t *s = cbm_store_open(fx->project);
    if (!s) {
        return -1;
    }
    cbm_node_t out;
    int rc = cbm_store_find_node_by_qn(s, fx->project, qn, &out);
    int result = 0;
    if (rc == CBM_STORE_OK) {
        result = (out.label && strcmp(out.label, label) == 0) ? 1 : 0;
        cbm_node_free_fields(&out);
    }
    cbm_store_close(s);
    return result;
}

/* Count edges of `type` anywhere in the project's store. */
static int catalog_count_edges(catalog_fixture_t *fx, const char *type) {
    cbm_store_t *s = cbm_store_open(fx->project);
    if (!s) {
        return -1;
    }
    cbm_edge_t *edges = NULL;
    int count = 0;
    int rc = cbm_store_find_edges_by_type(s, fx->project, type, &edges, &count);
    if (rc != CBM_STORE_OK) {
        cbm_store_close(s);
        return -1;
    }
    /* Every edge this pass writes must carry source:catalog. */
    for (int i = 0; i < count; i++) {
        if (!edges[i].properties_json || !strstr(edges[i].properties_json, "\"source\":\"catalog\"")) {
            cbm_store_free_edges(edges, count);
            cbm_store_close(s);
            return -1;
        }
    }
    cbm_store_free_edges(edges, count);
    cbm_store_close(s);
    return count;
}

/* ── Tests ───────────────────────────────────────────────────────────── */

TEST(catalog_emits_declared_edges) {
    const char *yaml = "kind: Component\n"
                       "metadata:\n"
                       "  annotations:\n"
                       "    github.com/project-slug: tkww/lambda-reg-data-sync\n"
                       "spec:\n"
                       "  type: service\n"
                       "  dependsOn:\n"
                       "    - resource:registry-sns/data-sync-topic\n"
                       "  providesApis:\n"
                       "    - api:registry-events/data-sync\n";
    catalog_fixture_t fx;
    ASSERT(catalog_fixture_begin(&fx, yaml));

    ASSERT_EQ(0, cbm_pass_catalog_run_path(fx.project, fx.catalog_path));

    /* one Resource node canonicalized to sns/data-sync */
    ASSERT_EQ(1, catalog_count_nodes(&fx, "Resource", "__resource__sns/data-sync"));
    /* one CatalogComponent node keyed by project (see pass_catalog.c's note on
     * why project-slug comes from the project param, not the annotation). */
    char comp_qn[128];
    snprintf(comp_qn, sizeof(comp_qn), "__component__%s", fx.project);
    ASSERT_EQ(1, catalog_count_nodes(&fx, "CatalogComponent", comp_qn));

    ASSERT_EQ(1, catalog_count_edges(&fx, "DEPENDS_ON"));
    ASSERT_EQ(1, catalog_count_edges(&fx, "DECLARES_PROVIDES"));
    ASSERT_EQ(0, catalog_count_edges(&fx, "DECLARES_CONSUMES"));

    catalog_fixture_end(&fx);
    PASS();
}

TEST(catalog_consumes_apis_edge) {
    const char *yaml = "kind: Component\n"
                       "spec:\n"
                       "  type: service\n"
                       "  consumesApis:\n"
                       "    - api:registry-events/couple-updated\n";
    catalog_fixture_t fx;
    ASSERT(catalog_fixture_begin(&fx, yaml));

    ASSERT_EQ(0, cbm_pass_catalog_run_path(fx.project, fx.catalog_path));
    ASSERT_EQ(1, catalog_count_nodes(&fx, "API", "__api__event/couple-updated"));
    ASSERT_EQ(1, catalog_count_edges(&fx, "DECLARES_CONSUMES"));

    catalog_fixture_end(&fx);
    PASS();
}

/* Multi-document splitter: two Component docs separated by "---", each
 * contributing its own DEPENDS_ON edge. This is the fragile part per the
 * brief — cbm_yaml_parse is single-document only, so the pass must split
 * BEFORE parsing, not rely on the parser to skip document markers itself. */
TEST(catalog_multi_document_split) {
    const char *yaml = "kind: Component\n"
                       "spec:\n"
                       "  type: service\n"
                       "  dependsOn:\n"
                       "    - resource:registry-sqs/order-queue\n"
                       "---\n"
                       "kind: API\n"
                       "spec:\n"
                       "  type: openapi\n";
    catalog_fixture_t fx;
    ASSERT(catalog_fixture_begin(&fx, yaml));

    ASSERT_EQ(0, cbm_pass_catalog_run_path(fx.project, fx.catalog_path));
    /* second doc is kind: API, not Component -- contributes nothing (v1 only
     * mints Resource/API nodes as edge targets of a Component's declared
     * refs, never from a standalone declaration). */
    ASSERT_EQ(1, catalog_count_nodes(&fx, "Resource", "__resource__sqs/order-queue"));
    ASSERT_EQ(1, catalog_count_edges(&fx, "DEPENDS_ON"));

    catalog_fixture_end(&fx);
    PASS();
}

/* CRLF line endings: the separator line itself is "---\r\n", not "---\n".
 * Before the fix, is_sep only matched p[3] == '\n' or '\0', so a CRLF
 * separator was invisible -- both documents got fed to cbm_yaml_parse
 * (single-document only) as one blob, and the second document's data was
 * silently dropped. Assert BOTH documents' contributions land: the first
 * doc's Resource/DEPENDS_ON edge AND the second doc's API/DECLARES_PROVIDES
 * edge, so a regression to LF-only detection fails this test. */
TEST(catalog_multi_document_split_crlf) {
    const char *yaml = "kind: Component\r\n"
                       "spec:\r\n"
                       "  type: service\r\n"
                       "  dependsOn:\r\n"
                       "    - resource:registry-sqs/crlf-queue\r\n"
                       "---\r\n"
                       "kind: Component\r\n"
                       "spec:\r\n"
                       "  type: service\r\n"
                       "  providesApis:\r\n"
                       "    - api:registry-events/crlf-check\r\n";
    catalog_fixture_t fx;
    ASSERT(catalog_fixture_begin(&fx, yaml));

    ASSERT_EQ(0, cbm_pass_catalog_run_path(fx.project, fx.catalog_path));
    /* first doc's edge */
    ASSERT_EQ(1, catalog_count_nodes(&fx, "Resource", "__resource__sqs/crlf-queue"));
    ASSERT_EQ(1, catalog_count_edges(&fx, "DEPENDS_ON"));
    /* second doc's edge -- dropped entirely if the CRLF separator isn't
     * recognized and both docs get concatenated into one parse. */
    ASSERT_EQ(1, catalog_count_nodes(&fx, "API", "__api__event/crlf-check"));
    ASSERT_EQ(1, catalog_count_edges(&fx, "DECLARES_PROVIDES"));

    catalog_fixture_end(&fx);
    PASS();
}

/* A "--- # comment" separator (valid YAML: a document-start marker may carry
 * trailing whitespace/a comment on the same line) must also split the
 * documents, not be swallowed into the preceding document's body. */
TEST(catalog_multi_document_split_separator_with_comment) {
    const char *yaml = "kind: Component\n"
                       "spec:\n"
                       "  type: service\n"
                       "  dependsOn:\n"
                       "    - resource:registry-sqs/comment-queue\n"
                       "--- # next component\n"
                       "kind: Component\n"
                       "spec:\n"
                       "  type: service\n"
                       "  providesApis:\n"
                       "    - api:registry-events/comment-check\n";
    catalog_fixture_t fx;
    ASSERT(catalog_fixture_begin(&fx, yaml));

    ASSERT_EQ(0, cbm_pass_catalog_run_path(fx.project, fx.catalog_path));
    ASSERT_EQ(1, catalog_count_nodes(&fx, "Resource", "__resource__sqs/comment-queue"));
    ASSERT_EQ(1, catalog_count_edges(&fx, "DEPENDS_ON"));
    ASSERT_EQ(1, catalog_count_nodes(&fx, "API", "__api__event/comment-check"));
    ASSERT_EQ(1, catalog_count_edges(&fx, "DECLARES_PROVIDES"));

    catalog_fixture_end(&fx);
    PASS();
}

/* Edge case: a trailing "---" with no following document, and no trailing
 * newline on the final content line. */
TEST(catalog_multi_document_trailing_separator_no_final_newline) {
    const char *yaml = "kind: Component\n"
                       "spec:\n"
                       "  type: service\n"
                       "  dependsOn:\n"
                       "    - resource:registry-sns/billing-topic\n"
                       "---";
    catalog_fixture_t fx;
    ASSERT(catalog_fixture_begin(&fx, yaml));

    ASSERT_EQ(0, cbm_pass_catalog_run_path(fx.project, fx.catalog_path));
    ASSERT_EQ(1, catalog_count_nodes(&fx, "Resource", "__resource__sns/billing"));
    ASSERT_EQ(1, catalog_count_edges(&fx, "DEPENDS_ON"));

    catalog_fixture_end(&fx);
    PASS();
}

/* component: refs are v2 — must not mint a node or edge in v1. */
TEST(catalog_component_ref_skipped) {
    const char *yaml = "kind: Component\n"
                       "spec:\n"
                       "  type: service\n"
                       "  dependsOn:\n"
                       "    - component:default/some-other-service\n";
    catalog_fixture_t fx;
    ASSERT(catalog_fixture_begin(&fx, yaml));

    ASSERT_EQ(0, cbm_pass_catalog_run_path(fx.project, fx.catalog_path));
    ASSERT_EQ(0, catalog_count_edges(&fx, "DEPENDS_ON"));

    catalog_fixture_end(&fx);
    PASS();
}

/* A pathologically long ref (namespace + name crafted so the canonicalized
 * form still fits its own bound, but the verbatim ref plus canon together
 * overflow the edge's 512-byte properties_json buffer) must be skipped, not
 * truncated-and-persisted. `ns` uses the "sns-<anything>" account-scoped
 * pattern (maps to a fixed 3-char "sns" transport regardless of length) so
 * it can be the full 63 chars the local ns buffer allows while barely
 * touching the canon budget; `name` is a 123-char core plus enough trailing
 * dashes to hit the 255-char cap that cbm_resource_canon_name allows before
 * its own truncation guard fires — the dashes collapse and get trimmed away
 * entirely, so they inflate the verbatim ref without inflating canon. This
 * is not a realistic Backstage ref; it exists solely to prove the
 * properties_json snprintf-truncation guard skips the edge instead of
 * writing malformed JSON. */
TEST(catalog_overlong_ref_skips_truncated_props) {
    char ns[64];
    memset(ns, 'x', sizeof(ns) - 1);
    ns[sizeof(ns) - 1] = '\0';
    memcpy(ns, "sns-", 4); /* keep the "sns-" prefix that maps to a fixed-length transport */

    char name[256];
    memset(name, 'y', 123);
    memset(name + 123, '-', 255 - 123);
    name[255] = '\0';

    char yaml[700];
    snprintf(yaml, sizeof(yaml),
             "kind: Component\n"
             "spec:\n"
             "  type: service\n"
             "  dependsOn:\n"
             "    - resource:%s/%s\n",
             ns, name);

    catalog_fixture_t fx;
    ASSERT(catalog_fixture_begin(&fx, yaml));

    ASSERT_EQ(0, cbm_pass_catalog_run_path(fx.project, fx.catalog_path));
    /* The edge must be skipped outright rather than carry truncated JSON. */
    ASSERT_EQ(0, catalog_count_edges(&fx, "DEPENDS_ON"));

    catalog_fixture_end(&fx);
    PASS();
}

/* Absent catalog-info.yaml: no-op, not an error. */
TEST(catalog_missing_file_is_noop) {
    catalog_fixture_t fx;
    ASSERT(catalog_fixture_begin(&fx, NULL));

    ASSERT_EQ(0, cbm_pass_catalog_run_path(fx.project, fx.catalog_path));
    ASSERT_EQ(0, catalog_count_edges(&fx, "DEPENDS_ON"));

    catalog_fixture_end(&fx);
    PASS();
}

/* ── Re-index regression: catalog nodes/edges must survive two full-rebuild
 * pipeline runs (the staging DB -> atomic rename swap) ─────────────────────
 *
 * predump_catalog emits through ctx->gbuf -- the SAME in-memory graph buffer
 * sibling predump passes (route-match et al.) write to -- which the pipeline
 * dumps to a STAGING db and then atomic-renames over the final db. This test
 * guards that path: if a regression made the catalog pass write straight to
 * the store instead (cbm_store_upsert_node/cbm_store_insert_edge, bypassing
 * gbuf), its nodes/edges would be silently discarded when the second run's
 * staging DB replaces the final DB, since they'd never have been folded into
 * gbuf for the rebuild to pick up.
 *
 * This reproduces the exact full-reindex mechanism used by
 * pipeline_adr_survives_full_reindex in tests/test_pipeline.c: run the real
 * pipeline (cbm_pipeline_new/run), which drives predump_catalog through
 * run_predump_passes exactly as production indexing does, then add enough
 * files to exceed the incremental threshold so the second run rebuilds the
 * DB via the staging path, and assert the catalog nodes/edges are still
 * present afterward.
 *
 * Hermeticity: cbm_pipeline_new is given an explicit db_path below, so
 * resolve_db_path() never consults CBM_CACHE_DIR/$HOME on its own -- but the
 * regression this test guards against (a catalog pass that reverts to
 * cbm_pass_catalog_run_path's cbm_store_open(project) resolution instead of
 * ctx->gbuf) WOULD consult it, falling back to $HOME/.cache when unset. Pin
 * CBM_CACHE_DIR at a throwaway temp dir for the duration of the test so that
 * regression, if reintroduced, cannot write into the developer's real home
 * cache. */
TEST(catalog_survives_full_reindex) {
    char tmp[256];
    snprintf(tmp, sizeof(tmp), "/tmp/cbm_catalog_reindex_XXXXXX");
    ASSERT(cbm_mkdtemp(tmp));

    char cache_dir[256];
    snprintf(cache_dir, sizeof(cache_dir), "/tmp/cbm_catalog_reindex_cache_XXXXXX");
    ASSERT(cbm_mkdtemp(cache_dir));
    const char *saved_cache = getenv("CBM_CACHE_DIR");
    char *saved_cache_copy = saved_cache ? strdup(saved_cache) : NULL;
    ASSERT(!saved_cache || saved_cache_copy);
    ASSERT_EQ(0, cbm_setenv("CBM_CACHE_DIR", cache_dir, 1));

    char db_path[512];
    snprintf(db_path, sizeof(db_path), "%s/test.db", tmp);

    char main_path[512];
    snprintf(main_path, sizeof(main_path), "%s/main.py", tmp);
    FILE *f = fopen(main_path, "w");
    ASSERT_NOT_NULL(f);
    fprintf(f, "def foo():\n    pass\n");
    fclose(f);

    char catalog_path[512];
    snprintf(catalog_path, sizeof(catalog_path), "%s/catalog-info.yaml", tmp);
    f = fopen(catalog_path, "w");
    ASSERT_NOT_NULL(f);
    fprintf(f, "kind: Component\n"
               "spec:\n"
               "  type: service\n"
               "  dependsOn:\n"
               "    - resource:registry-sns/reindex-topic\n"
               "  providesApis:\n"
               "    - api:registry-events/reindex-check\n");
    fclose(f);

    cbm_pipeline_t *p1 = cbm_pipeline_new(tmp, db_path, CBM_MODE_FULL);
    ASSERT_NOT_NULL(p1);
    ASSERT_EQ(cbm_pipeline_run(p1), 0);
    const char *project = cbm_pipeline_project_name(p1);
    char project_copy[256];
    snprintf(project_copy, sizeof(project_copy), "%s", project);
    cbm_pipeline_free(p1);

    /* Sanity: first index produced the catalog node. */
    cbm_store_t *s1 = cbm_store_open_path(db_path);
    ASSERT_NOT_NULL(s1);
    cbm_node_t out = {0};
    ASSERT_EQ(cbm_store_find_node_by_qn(s1, project_copy, "__resource__sns/reindex", &out),
             CBM_STORE_OK);
    cbm_node_free_fields(&out);
    cbm_store_close(s1);

    /* Force a full re-index: add enough files to exceed the incremental
     * threshold, same technique as pipeline_adr_survives_full_reindex. */
    for (int i = 0; i < 4; i++) {
        char extra[512];
        snprintf(extra, sizeof(extra), "%s/extra%d.py", tmp, i);
        f = fopen(extra, "w");
        ASSERT_NOT_NULL(f);
        fprintf(f, "def g%d():\n    return %d\n", i, i);
        fclose(f);
    }

    cbm_pipeline_t *p2 = cbm_pipeline_new(tmp, db_path, CBM_MODE_FULL);
    ASSERT_NOT_NULL(p2);
    ASSERT_EQ(cbm_pipeline_run(p2), 0);
    cbm_pipeline_free(p2);

    /* The catalog node/edge must survive the rebuild. */
    cbm_store_t *s2 = cbm_store_open_path(db_path);
    ASSERT_NOT_NULL(s2);
    memset(&out, 0, sizeof(out));
    ASSERT_EQ(cbm_store_find_node_by_qn(s2, project_copy, "__resource__sns/reindex", &out),
             CBM_STORE_OK);
    ASSERT_STR_EQ(out.label, "Resource");
    cbm_node_free_fields(&out);

    cbm_edge_t *edges = NULL;
    int count = 0;
    ASSERT_EQ(
        cbm_store_find_edges_by_type(s2, project_copy, "DEPENDS_ON", &edges, &count),
        CBM_STORE_OK);
    ASSERT_EQ(1, count);
    ASSERT(edges[0].properties_json &&
          strstr(edges[0].properties_json, "\"source\":\"catalog\""));
    cbm_store_free_edges(edges, count);

    cbm_store_close(s2);
    th_rmtree(tmp);

    if (saved_cache_copy) {
        (void)cbm_setenv("CBM_CACHE_DIR", saved_cache_copy, 1);
        free(saved_cache_copy);
    } else {
        (void)cbm_unsetenv("CBM_CACHE_DIR");
    }
    th_rmtree(cache_dir);
    PASS();
}

void suite_catalog(void);
void suite_catalog(void) {
    RUN_TEST(catalog_emits_declared_edges);
    RUN_TEST(catalog_consumes_apis_edge);
    RUN_TEST(catalog_multi_document_split);
    RUN_TEST(catalog_multi_document_split_crlf);
    RUN_TEST(catalog_multi_document_split_separator_with_comment);
    RUN_TEST(catalog_multi_document_trailing_separator_no_final_newline);
    RUN_TEST(catalog_component_ref_skipped);
    RUN_TEST(catalog_overlong_ref_skips_truncated_props);
    RUN_TEST(catalog_missing_file_is_noop);
    RUN_TEST(catalog_survives_full_reindex);
}
