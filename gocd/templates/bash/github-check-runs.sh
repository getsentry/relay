#!/bin/bash

checks-githubactions-checkruns2 \
    getsentry/relay \
    "${GO_REVISION_RELAY_REPO}" \
    "Required checks" \
    "Publish Relay to Internal AR (relay)" \
    "Publish Relay to Internal AR (relay-pop)" \
    "Upload build artifacts to gocd (relay)" \
    "Upload build artifacts to gocd (relay-pop)" \
