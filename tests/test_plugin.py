import os
import shutil
import subprocess
import tempfile
import unittest

import pytest
import invest_compute_plugin


class InVESTComputePluginTests(unittest.TestCase):

    def setUp(self):
        self.workspace_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.workspace_dir)

    def testExecute(self):
        datastack_url = 'https://raw.githubusercontent.com/natcap/invest-compute/refs/heads/main/tests/test_data/invest_carbon_datastack.tgz'
        datastack_tgz_path = os.path.join(self.workspace_dir, 'datastack.tgz')
        datastack_dir = os.path.join(self.workspace_dir, 'datastack')
        os.makedirs(datastack_dir)
        subprocess.run(['curl', '-o', datastack_tgz_path, datastack_url])
        subprocess.run(['tar', '-xzvf', datastack_tgz_path, '-C', datastack_dir])
        datastack_path = os.path.join(datastack_dir, 'parameters.invest.json')
        workspace = os.path.join(self.workspace_dir, 'workspace')

        invest_compute_plugin.execute({
            'workspace_dir': workspace,
            'datastack_path_1': datastack_path,
            'datastack_path_2': datastack_path,
            'datastack_path_3': datastack_path,
            'api_key': os.environ['INVEST_COMPUTE_PLUGIN_API_KEY'],
            'json_credentials_path': os.environ['INVEST_COMPUTE_PLUGIN_JSON_CREDENTIALS_PATH']
        })
        self.assertEqual(
        	set(os.listdir(workspace)),
        	{
        		'datastack_1', 'datastack_2', 'datastack_3',
        	 	'datastack_1.tar.gz', 'datastack_2.tar.gz', 'datastack_3.tar.gz'
        	}
        )
        for i in range(1, 4):
	        self.assertEqual(
		        set(os.listdir(os.path.join(workspace, f'datastack_{i}'))),
		        {
		            'datastack',                 # extracted datastack directory
		            'stdout.log',                # stdout from the slurm job
		            'stderr.log',                # stderr from the slurm job
		            'script.slurm',              # the slurm script sent to sbatch
		            'carbon_workspace'           # the invest model workspace directory
		        }
    		)


