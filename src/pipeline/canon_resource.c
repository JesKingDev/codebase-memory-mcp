/*
 * canon_resource.c — Canonical naming for messaging resources/topics.
 *
 * See canon_resource.h for the contract and the PARITY CONTRACT note:
 * this MUST stay byte-identical to the Python `derive_canon` sibling.
 */

#include "pipeline/canon_resource.h"

#include <ctype.h>
#include <stdio.h>
#include <string.h>

/* Map a catalog namespace to its transport prefix. Unrecognized
 * namespaces (e.g. datastore namespaces) pass through unchanged. */
static const char *ns_transport(const char *ns) {
    if (!strcmp(ns, "registry-sns")) {
        return "sns";
    }
    if (!strcmp(ns, "registry-sqs")) {
        return "sqs";
    }
    if (!strcmp(ns, "registry-rabbitmq") || !strcmp(ns, "registry-databus")) {
        return "rabbitmq";
    }
    if (!strcmp(ns, "registry-events") || !strcmp(ns, "rabbitmq-registry")) {
        return "event";
    }
    if (!strncmp(ns, "sns-", 4)) {
        return "sns"; /* account-scoped ARN namespace */
    }
    return ns; /* datastore namespaces pass through */
}

bool cbm_resource_canon_name(const char *ns, const char *name, char *out, size_t out_sz) {
    if (!ns || !name || !out) {
        return false;
    }

    /* Lowercase into a working buffer. Over-long input must fail loudly
     * rather than silently truncate: this function is a parity twin of the
     * Python `derive_canon`, which has no such cap, so a truncated-but-true
     * result here could wrongly collapse two distinct long names to the
     * same canon. */
    char n[256];
    size_t j = 0;
    for (size_t i = 0; name[i]; i++) {
        if (j + 1 >= sizeof(n)) {
            return false; /* name does not fit the working buffer */
        }
        n[j++] = (char)tolower((unsigned char)name[i]);
    }
    n[j] = '\0';

    /* Strip a single environment-stage prefix, longest match first. */
    static const char *stage[] = {"production-topic-", "production-", "prod-"};
    for (size_t s = 0; s < 3; s++) {
        size_t pl = strlen(stage[s]);
        if (!strncmp(n, stage[s], pl)) {
            memmove(n, n + pl, strlen(n + pl) + 1);
            break;
        }
    }

    size_t len = strlen(n);

    /* Preserve a trailing DLQ marker across suffix-stripping. */
    bool dlq = len >= 4 && !strcmp(n + len - 4, "-dlq");
    if (dlq) {
        n[len - 4] = '\0';
        len -= 4;
    }

    /* Strip a single structural suffix. */
    static const char *suf[] = {"-topic", "-sns"};
    for (size_t s = 0; s < 2; s++) {
        size_t sl = strlen(suf[s]);
        if (len >= sl && !strcmp(n + len - sl, suf[s])) {
            n[len - sl] = '\0';
            len -= sl;
            break;
        }
    }

    /* Normalize '.'/'_' separators to '-'. */
    for (size_t i = 0; i < len; i++) {
        if (n[i] == '.' || n[i] == '_') {
            n[i] = '-';
        }
    }

    /* Collapse repeated dashes in place. */
    char c[256];
    size_t k = 0;
    for (size_t i = 0; i < len; i++) {
        if (n[i] == '-' && k > 0 && c[k - 1] == '-') {
            continue;
        }
        c[k++] = n[i];
    }
    c[k] = '\0';

    /* Trim leading/trailing dashes (mirrors Python derive_canon's
     * .strip("-")), e.g. a stage prefix that consumed the only separator. */
    size_t start = 0;
    while (c[start] == '-') {
        start++;
    }
    size_t end = strlen(c + start);
    while (end > 0 && c[start + end - 1] == '-') {
        end--;
    }
    memmove(c, c + start, end);
    c[end] = '\0';

    int wrote = snprintf(out, out_sz, "%s/%s%s", ns_transport(ns), c, dlq ? "-dlq" : "");
    return wrote > 0 && (size_t)wrote < out_sz;
}
