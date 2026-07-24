#ifndef CBM_CANON_RESOURCE_H
#define CBM_CANON_RESOURCE_H

/*
 * canon_resource.h — Canonical naming for messaging resources/topics
 * discovered from Backstage catalog-info.yaml ingestion.
 *
 * A given SNS topic, SQS queue, or RabbitMQ exchange is routinely named
 * differently by the team that provisions it (Terraform/CloudFormation
 * resource name), the team that publishes to it (catalog-info.yaml
 * `resource`/`spec.dependsOn` ref), and the team that consumes it (an
 * AsyncAPI channel name). cbm_resource_canon_name() normalizes a
 * (namespace, name) pair from any of those sources down to a single
 * "<transport>/<canonical-name>" string, so the indexer can converge
 * producer and consumer edges onto the same node regardless of which
 * spelling the source YAML used.
 *
 * PARITY CONTRACT: an identical canonicalizer exists as Python
 * `derive_canon` (catalog_guardrails/canon.py, standards-monorepo
 * catalog-guardrails package). The two MUST produce byte-identical
 * output for the same inputs — this is what lets the pre-commit
 * catalog-info.yaml gate and this C indexer agree on node identity.
 * Do not "improve" the normalization rules here without updating both
 * implementations and their parity test fixtures together.
 *
 * Scope note: `derive_canon` is the pure, registry-free rule. A
 * separate function on the Python side, `canon_ref`, additionally
 * consults an alias table (resources.yaml) for spellings the pure rule
 * cannot recover (e.g. a separator-free "datasync" that needs a known
 * word-boundary reinserted). That alias-table behavior is out of scope
 * for `cbm_resource_canon_name`, which mirrors `derive_canon` only.
 */

#include <stdbool.h>
#include <stddef.h>

/* Canonicalize (ns, name) into out as "<transport>/<canonical-name>".
 * Lowercases, strips environment-stage prefixes ("production-topic-",
 * "production-", "prod-") and structural suffixes ("-topic", "-sns"),
 * preserves a trailing "-dlq" marker, normalizes '.'/'_' separators to
 * '-', and collapses repeated dashes. The namespace maps to a transport
 * prefix (sns, sqs, rabbitmq, event, ...); unrecognized namespaces pass
 * through unchanged (datastore namespaces).
 *
 * Returns false (and leaves out contents unspecified) when ns, name, or
 * out is NULL, or when the canonicalized result would not fit in out_sz
 * bytes. */
bool cbm_resource_canon_name(const char *ns, const char *name, char *out, size_t out_sz);

#endif /* CBM_CANON_RESOURCE_H */
