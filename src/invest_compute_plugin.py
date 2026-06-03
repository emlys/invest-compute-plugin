from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import logging
import os
from pathlib import Path
import subprocess
import time
import urllib

from google.cloud import storage
import pygeoprocessing
import requests

from natcap.invest import datastack
from natcap.invest.file_registry import FileRegistry
from natcap.invest import spec
from natcap.invest import validation

LOGGER = logging.getLogger(__name__)
GCP_PROJECT_NAME = 'sdss-sdss-invest-compute'
DATASTACK_BUCKET_NAME = 'invest_compute_client_datastacks'
INVEST_COMPUTE_URL = 'https://compute.naturalcapitalalliance.org'

MODEL_SPEC = spec.ModelSpec(
    model_id="invest_compute_plugin",
    model_title="invest-compute demo plugin",
    module_name=__name__,
    userguide='',
    input_field_order=[[
        'workspace_dir', 'datastack_path_1', 'datastack_path_2', 'datastack_path_3',
        'api_key', 'json_credentials_path']],
    inputs=[
        spec.WORKSPACE,
        spec.FileInput(
            id='datastack_path_1',
            name='datastack #1',
            about=(
                'Path to an invest datastack to execute. This may be either a json datastack '
                'that references the input data, or a tar.gz datastack archive that contains '
                'all the input data.')
        ),
        spec.FileInput(
            id='datastack_path_2',
            name='datastack #2',
            about=(
                'Path to an invest datastack to execute. This may be either a json datastack '
                'that references the input data, or a tar.gz datastack archive that contains '
                'all the input data.')
        ),
        spec.FileInput(
            id='datastack_path_3',
            name='datastack #3',
            about=(
                'Path to an invest datastack to execute. This may be either a json datastack '
                'that references the input data, or a tar.gz datastack archive that contains '
                'all the input data.')
        ),
        spec.StringInput(
            id='api_key',
            name='invest-compute API key',
            about=(
                'invest-compute API key. You may request this from the NatCap '
                'software team. This key is needed for the plugin to authenticate '
                'to the invest-compute server in order to execute an invest model.')
        ),
        spec.FileInput(
            id='json_credentials_path',
            name='service account JSON key',
            about=(
                'Path to a Google Cloud service account JSON key file. You may '
                'request this from the NatCap software team. This key is needed '
                'for the plugin to authenticate to the Google Cloud storage bucket '
                'where your datastack will be uploaded.')
        )
    ],
    outputs=[
        spec.FileOutput(id='datastack_archive_1', path='datastack_1.tar.gz'),
        spec.FileOutput(id='datastack_archive_2', path='datastack_2.tar.gz'),
        spec.FileOutput(id='datastack_archive_3', path='datastack_3.tar.gz'),
        spec.FileOutput(id='output_registry', path='output_registry.json')
    ]
)


def download_gcs_folder(bucket_uri, target_dir):
    """Download all files from a folder in a GCS bucket folder to a target directory.

    Args:
        bucket_uri: bucket folder path e.g. gs://bucket_name/bucket_folder/
        target_dir: target directory where contents will be downloaded

    Returns:
        None
    """
    parsed_url = urllib.parse.urlsplit(bucket_uri)
    client = storage.Client(project=GCP_PROJECT_NAME)
    bucket = client.bucket(parsed_url.netloc)  # parse out the bucket name
    dir_path = parsed_url.path.lstrip('/') # the path within the bucket
    for blob in bucket.list_blobs(prefix=dir_path):
        target_path = Path(target_dir, *Path(blob.name).parts[1:])
        os.makedirs(target_path.parent, exist_ok=True)
        LOGGER.info(f'Downloading {blob.name} to {target_path}...')
        blob.download_to_filename(target_path)


def archive_and_upload_datastack(datastack_path, target_tgz_path, client):
    """Upload a tar.gz archive of a local datastack to the google cloud bucket.

    Args:
        datastack_path: path to local datastack (json or tar.gz)
        target_tgz_path: path to build local tar.gz archive if needed
        client: google.cloud.storage.Client

    Returns:
        public url of uploaded datastack archive
    """
    # Build a tar.gz archive of the local datastack, if needed
    datastack_type, parameter_set = datastack.get_datastack_info(datastack_path)
    if datastack_type == 'archive':
        datastack_path = datastack_path
    else:
        LOGGER.info('building datastack archive')
        datastack.build_datastack_archive(parameter_set.args, parameter_set.model_id, target_tgz_path)

    # upload the archived datastack to the storage bucket
    LOGGER.info('uploading datastack archive to google cloud bucket')
    with open(target_tgz_path, 'rb') as f:
        digest = hashlib.file_digest(f, 'md5')

    bucket = client.bucket(DATASTACK_BUCKET_NAME)
    blob = bucket.blob(f'{digest.hexdigest()}.tar.gz')
    blob.upload_from_filename(target_tgz_path)
    return blob.public_url


def launch_datastack_run(datastack_url, api_key):
    """Start an invest-compute model run on a given datastack.

    Args:
        datastack_url: public downloadable url to the tar.gz datastack archive
        api_key: invest-compute API key

    Returns:
        invest-compute job ID
    """
    # # validate the datastack on invest-compute
    # response = requests.post(
    #     f'{INVEST_COMPUTE_URL}/processes/invest-validate/execution?key={args["api_key"]}',
    #     json={'inputs': {'datastack_url': blob.public_url}}
    # )
    # print(response, response.text)
    # if response.status_code != 200:
    #     raise ValueError('validation returned non-200')
    # data = json.loads(response.get_data(as_text=True))
    # print(data)
    # if data['validation_results']:
    #     raise ValueError('failed validation')

    # initiate an invest-compute run
    LOGGER.info('launching model run on invest-compute')
    response = requests.post(
        f'{INVEST_COMPUTE_URL}/processes/invest-execute/execution?key={api_key}',
        json={'inputs': {'datastack_url': datastack_url}},
        headers={'Prefer': 'respond-async'}
    )
    if response.status_code != 201:
        raise ValueError('Execution request failed: {response.text} {response.status_code}')

    response_data = response.json()
    if response_data['status'] != 'accepted':
        raise ValueError('job not accepted')
    LOGGER.info(f'job accepted. job id: {response_data["jobID"]}')
    return response_data["jobID"]


def download_results_when_complete(job_id, target_dir):
    """Poll invest-compute job status and download results when completed.

    Args:
        job_id: invest-compute job ID
        target_dir: path to directory to download results

    Returns:
        None
    """
    try:
        while True:
            job_response = requests.get(
                f'{INVEST_COMPUTE_URL}/jobs/{job_id}'
            ).json()
            LOGGER.info(f'status of job {job_id}: {job_response["status"]}')
            if job_response['status'] == 'successful':
                break
            elif job_response['status'] in {'failed', 'dismissed'}:
                raise ValueError(f'job {job_id} {job_response["status"]}')
            time.sleep(5)

        # download the results into the workspace
        results_response = requests.get(
            f'{INVEST_COMPUTE_URL}/jobs/{job_id}/results?f=json'
        ).json()
        LOGGER.info('downloading model results to local workspace')
        LOGGER.info(results_response["workspace_url"])
        download_gcs_folder(f'{results_response["workspace_url"]}/', target_dir)
        LOGGER.info('after')
    except Exception as ex:
        LOGGER.exception('An error occurred')


def execute(args):
    args = MODEL_SPEC.preprocess_inputs(args)
    MODEL_SPEC.create_output_directories(args)
    file_registry = FileRegistry(
        outputs=MODEL_SPEC.outputs,
        workspace_dir=args['workspace_dir'])

    storage_client = storage.Client.from_service_account_json(args['json_credentials_path'])

    with ThreadPoolExecutor(max_workers=3) as pool:
        for i in range(1, 4):
            if args[f'datastack_path_{i}']:
                target_dir = Path(args['workspace_dir']) / f'datastack_{i}'
                os.makedirs(target_dir)
                datastack_url = archive_and_upload_datastack(
                    datastack_path=args[f'datastack_path_{i}'],
                    target_tgz_path=file_registry[f'datastack_archive_{i}'],
                    client=storage_client)
                job_id = launch_datastack_run(
                    datastack_url=datastack_url,
                    api_key=args["api_key"])
                pool.submit(
                    download_results_when_complete,
                    job_id=job_id,
                    target_dir=target_dir)

    return file_registry.registry


@validation.invest_validator
def validate(args, limit_to=None):
    return validation.validate(args, MODEL_SPEC)
