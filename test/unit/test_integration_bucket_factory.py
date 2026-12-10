######################################################################
#
# File: test/unit/test_integration_bucket_factory.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
import pytest
from b2sdk.v3.testing import BucketManager

from test.integration.conftest import bucket_factory


@pytest.fixture
def simulated_bucket_manager(authorized_b2_cli):
    return BucketManager(
        dont_cleanup_old_buckets=True,
        b2_api=authorized_b2_cli.b2_api,
        current_run_prefix='clitstfactory',
    )


def test_bucket_factory_creates_buckets_on_demand_and_deletes_them(simulated_bucket_manager):
    b2_api = simulated_bucket_manager.b2_api
    factory = bucket_factory.__wrapped__(simulated_bucket_manager)
    create_bucket = next(factory)

    default_bucket = create_bucket()
    private_bucket = create_bucket(bucket_type='allPrivate')
    private_bucket.upload_bytes(b'data', 'file.txt')

    assert default_bucket.type_ == 'allPublic'
    assert private_bucket.type_ == 'allPrivate'
    assert {bucket.name for bucket in b2_api.list_buckets()} == {
        default_bucket.name,
        private_bucket.name,
    }

    with pytest.raises(StopIteration):
        next(factory)  # fixture teardown

    assert b2_api.list_buckets() == []


def test_bucket_factory_cleans_remaining_buckets_when_one_cleanup_fails(
    simulated_bucket_manager, monkeypatch
):
    factory = bucket_factory.__wrapped__(simulated_bucket_manager)
    create_bucket = next(factory)

    first_bucket = create_bucket()
    second_bucket = create_bucket()

    clean_bucket = simulated_bucket_manager.clean_bucket
    cleaned = []

    def failing_clean_bucket(bucket):
        cleaned.append(bucket.name)
        if bucket.name == second_bucket.name:
            raise RuntimeError('cleanup failed')
        clean_bucket(bucket)

    monkeypatch.setattr(simulated_bucket_manager, 'clean_bucket', failing_clean_bucket)

    with pytest.raises(RuntimeError, match='cleanup failed'):
        next(factory)  # fixture teardown

    assert cleaned == [second_bucket.name, first_bucket.name]
    assert [bucket.name for bucket in simulated_bucket_manager.b2_api.list_buckets()] == [
        second_bucket.name
    ]
