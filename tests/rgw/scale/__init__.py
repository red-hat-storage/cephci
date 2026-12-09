"""Shared plumbing for the RGW scale review scenarios (R1-R33).

Source of the scenarios: rgw_scale_review_test_scenarios.md — code review of
release-10.umbrella @ b5c6f4f290d against the mirrored production config dump
(110 RGW daemons, ~1000 OSDs, 6 mons, multisite peer).

Layout:
    custom_conf.py  - production-mirrored config map + applier/verifier
    utils.py        - cluster/RGW/S3 helpers shared by the test modules
"""
