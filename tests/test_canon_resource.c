/*
 * test_canon_resource.c -- Unit tests for cbm_resource_canon_name().
 *
 * Cases mirror the parity table shared with the Python `derive_canon`
 * sibling (catalog-ingestion plan, task 1) -- the two implementations
 * MUST produce byte-identical output for identical inputs.
 */
#include "test_framework.h"
#include "../src/pipeline/canon_resource.h"

#include <stdbool.h>
#include <string.h>

/* Not an ASSERT-using helper: ASSERT expands to `return 1/0/-1`, which only
 * type-checks inside a TEST (which returns int). This helper returns
 * const char*, so it just runs the call and hands the buffer back; each
 * TEST below asserts on both the bool result and the string. */
static const char *canon(const char *ns, const char *name, bool *ok) {
    static char buf[128];
    *ok = cbm_resource_canon_name(ns, name, buf, sizeof(buf));
    return buf;
}

TEST(canon_resource_sns_basic) {
    bool ok;
    const char *r = canon("registry-sns", "data-sync", &ok);
    ASSERT_TRUE(ok);
    ASSERT_STR_EQ("sns/data-sync", r);
    PASS();
}

TEST(canon_resource_sns_strips_topic_suffix) {
    bool ok;
    const char *r = canon("registry-sns", "data-sync-topic", &ok);
    ASSERT_TRUE(ok);
    ASSERT_STR_EQ("sns/data-sync", r);
    PASS();
}

TEST(canon_resource_sns_datasync_pure_rule) {
    bool ok;
    const char *r = canon("registry-sns", "datasync-topic", &ok);
    ASSERT_TRUE(ok);
    ASSERT_STR_EQ("sns/datasync", r);
    PASS();
}

/* NOTE: task-1-brief.md's parity table also listed
 * canon("registry-sns", "datasync-topic") -> "sns/data-sync", but that case
 * is NOT part of the derive_canon pure-rule parity contract this function
 * mirrors -- it only resolves through the separate alias-table lookup
 * (canon_ref + resources.yaml) in the standards-monorepo guardrails package.
 * See catalog_guardrails/canon.py's derive_canon() (no "datasync-topic" case
 * in its own test_derive_canon parametrize list) and tests/test_canon.py's
 * test_registry_alias_wins_over_rule, which states outright: "no pure rule
 * can reinsert the word boundary into 'datasync'". Reproducing that case
 * here against the pure function would diverge from the real ground truth,
 * not converge with it -- so it is intentionally omitted. */

TEST(canon_resource_sns_strips_env_stage_prefix) {
    bool ok;
    const char *r = canon("registry-sns", "production-topic-product-sync", &ok);
    ASSERT_TRUE(ok);
    ASSERT_STR_EQ("sns/product-sync", r);
    PASS();
}

TEST(canon_resource_sqs_strips_prod_prefix) {
    bool ok;
    const char *r = canon("registry-sqs", "prod-data-sync", &ok);
    ASSERT_TRUE(ok);
    ASSERT_STR_EQ("sqs/data-sync", r);
    PASS();
}

TEST(canon_resource_sqs_preserves_dlq) {
    bool ok;
    const char *r = canon("registry-sqs", "prod-data-sync-dlq", &ok);
    ASSERT_TRUE(ok);
    ASSERT_STR_EQ("sqs/data-sync-dlq", r);
    PASS();
}

TEST(canon_resource_rabbitmq_dotted_to_dashed) {
    bool ok;
    const char *r = canon("rabbitmq-registry", "registry.couple.v1.member", &ok);
    ASSERT_TRUE(ok);
    ASSERT_STR_EQ("event/registry-couple-v1-member", r);
    PASS();
}

TEST(canon_resource_null_safety) {
    char buf[128];
    ASSERT_FALSE(cbm_resource_canon_name(NULL, "x", buf, sizeof(buf)));
    ASSERT_FALSE(cbm_resource_canon_name("registry-sns", NULL, buf, sizeof(buf)));
    ASSERT_FALSE(cbm_resource_canon_name("registry-sns", "x", NULL, sizeof(buf)));
    PASS();
}

TEST(canon_resource_truncation) {
    char tiny[4];
    ASSERT_FALSE(cbm_resource_canon_name("registry-sns", "data-sync-topic", tiny, sizeof(tiny)));
    PASS();
}

/* Over-long `name` (>256 chars) must not silently truncate-and-succeed: the
 * Python `derive_canon` parity twin has no such cap, so a truncated-but-true
 * result here could wrongly collapse two distinct over-long names to the
 * same canon. This guards the loud-failure fix, not a real Backstage input --
 * real resource names are far shorter. */
TEST(canon_resource_overlong_name_fails_loudly) {
    char longname[300];
    memset(longname, 'a', sizeof(longname) - 1);
    longname[sizeof(longname) - 1] = '\0';
    char buf[512];
    ASSERT_FALSE(cbm_resource_canon_name("registry-sns", longname, buf, sizeof(buf)));
    PASS();
}

void suite_canon_resource(void);
void suite_canon_resource(void) {
    RUN_TEST(canon_resource_sns_basic);
    RUN_TEST(canon_resource_sns_strips_topic_suffix);
    RUN_TEST(canon_resource_sns_datasync_pure_rule);
    RUN_TEST(canon_resource_sns_strips_env_stage_prefix);
    RUN_TEST(canon_resource_sqs_strips_prod_prefix);
    RUN_TEST(canon_resource_sqs_preserves_dlq);
    RUN_TEST(canon_resource_rabbitmq_dotted_to_dashed);
    RUN_TEST(canon_resource_null_safety);
    RUN_TEST(canon_resource_truncation);
    RUN_TEST(canon_resource_overlong_name_fails_loudly);
}
