"""Dataset definitions, model recipes, evaluation budgets and deployment settings."""
from dataclasses import dataclass
from pathlib import Path
import os
import xml.etree.ElementTree as ET

import pandas as pd
import yaml

from .common import digest, identifier

PACKAGE = Path(__file__).parent
DATASETS = ('movielens100k', 'kuairand', 'kuairec', 'criteo1m')
SEED = 123
EVAL_ROWS = 20_000
EVAL_QUERIES = 1_000
API_BATCH = 512  # Prediction request rows; independent of training batch_size.
ITEM_BATCH = 256  # Item embeddings per catalog-loading request.
RECALL_WORKERS = 4
K = 50
# Keep the official matrix in a stable order. Custom runs use --model-config.
MODELS = ('dssm', 'wide_and_deep', 'deepfm', 'rocket_launching', 'catboost', 'lightgbm', 'xgboost', 'mmoe')


@dataclass(frozen=True)
class Feature:
    name: str
    type: str
    role: str = 'context'


@dataclass(frozen=True)
class Task:
    id: str
    column: str


def read_dataset_definition(path):
    path = Path(path)
    value = yaml.safe_load(path.read_text())
    if value['id'] not in DATASETS:
        raise ValueError('Unknown bundled dataset')
    return value, {'dataset_config_sha256': digest(path)}


def dataset_definition(name):
    if name not in DATASETS:
        raise ValueError(f'Unknown dataset: {name}')
    return read_dataset_definition(PACKAGE / 'configs/datasets' / f'{name}.yaml')[0]


@dataclass
class ModelConfig:
    name: str
    kind: str
    model: str
    view: str
    features: list[Feature]
    tasks: list[Task]
    output: dict
    parameters: dict

    def sql_parameters(self, dataset, env):
        family = self.model.split('.')[0]
        params = dict(self.parameters, model=self.model, random_seed=SEED,
                      label_columns=','.join(t.column for t in self.tasks),
                      version=env.versions[family])
        if family == 'tzrec':
            for feature in self.features:
                if feature.type not in ('STRING', 'ARRAY<STRING>'):
                    continue
                values = dataset.train[feature.name]
                if self.kind == 'retrieval' and feature.role == 'item':
                    values = pd.concat([values, dataset.items[feature.name]], ignore_index=True)
                if feature.type.startswith('ARRAY'):
                    values = values.explode()
                capacity = max(2, int(values.dropna().nunique()) * 20)
                params.setdefault(f'column.{feature.name}.bucket_size', min(1 << (capacity - 1).bit_length(), 4_194_304))
        if self.kind == 'retrieval':
            for role in ('user', 'item'):
                params[role + '_features'] = ','.join(f.name for f in self.features if f.role == role)
        if len(self.tasks) > 1:
            params.update({f'task.{t.column}.type': 'binary' for t in self.tasks})
        return params


def read_recipe(path):
    recipe = yaml.safe_load(Path(path).read_text())
    if not isinstance(recipe, dict):
        raise ValueError(f'Expected a model mapping in {path}')
    required = {'name', 'type', 'model', 'view', 'output'}
    if required - recipe.keys():
        raise ValueError(f'Missing model fields: {sorted(required - recipe.keys())}')
    identifier(recipe['name'])
    if recipe['name'] == 'all' or recipe['type'] not in ('ranking', 'retrieval'):
        raise ValueError('Use a model name other than all and type ranking or retrieval')
    if not isinstance(recipe['model'], str) or not isinstance(recipe.get('datasets', {}), dict):
        raise ValueError('Expected a SQLRec model name and a mapping of dataset overrides')
    allowed = {'parameters', 'view', 'features', 'include_features', 'numeric_normalizer'}
    unknown = recipe.keys() - required - allowed - {'datasets'}
    if unknown:
        raise ValueError(f'Unknown model fields: {sorted(unknown)}')
    for name, override in recipe.get('datasets', {}).items():
        if not isinstance(override, dict) or override.keys() - allowed:
            raise ValueError(f'Invalid dataset override for {name}')
    family, _, model = recipe['model'].partition('.')
    if family not in ('tzrec', 'gbdt') or not model:
        raise ValueError('Expected a SQLRec model such as tzrec.deepfm or gbdt.catboost')
    output = recipe['output']
    if not isinstance(output, dict) or not output:
        raise ValueError('Specify the SQLRec output columns')
    for column in output.values():
        identifier(column)
    if 'row_id' in output.values() or (recipe['type'] == 'ranking' and len(set(output.values())) != len(output)):
        raise ValueError('Output columns must be distinct from one another and row_id')
    return recipe


def select_features(definition, view, options):
    spec = definition['views'][view]
    # Training tables contain the complete view. History rates are opt-in inputs.
    optional = {s['rate'] for s in definition['preparation'].get('statistics', []) if 'rate' in s}
    include = options.get('include_features', [])
    names = options.get('features')
    if not isinstance(include, list):
        raise ValueError('include_features must be a list')
    if names is None:
        names = [n for n in spec['features'] if n not in optional or n in include]
    if not isinstance(names, list) or not names or len(names) != len(set(names)):
        raise ValueError(f'Expected a nonempty list of unique features for {view}')
    missing = (set(names) | set(include)) - set(spec['features'])
    if missing:
        raise ValueError(f"Unknown features in {definition['id']}/{view}: {sorted(missing)}")
    labels = {t['column'] for t in definition['tasks'].values()}
    query_key = definition.get('dataset', {}).get('query_key')
    if set(names) & (labels | {'row_id', 'query_id', query_key, 'feature_id', 'source'}):
        raise ValueError('Labels and audit identities cannot be model features')
    return [Feature(name, **definition['columns'][name]) for name in names]


def resolve_model(recipe, definition):
    """Skip missing views and reject malformed configurations before connecting."""
    override = recipe.get('datasets', {}).get(definition['id'], {})
    options = {**recipe, **override}
    view = options['view']
    if view not in definition['views']:
        return None
    kind = recipe['type']
    if (kind == 'retrieval') != (view == 'recall'):
        raise ValueError('Only retrieval models use the positive-only recall view')

    features = select_features(definition, view, options)
    tasks = [Task(t, definition['tasks'][t]['column']) for t in definition['views'][view]['tasks']]
    params = {**recipe.get('parameters', {}), **override.get('parameters', {})}
    reserved = {'model', 'random_seed', 'version', 'label_columns', 'user_features', 'item_features'}
    if params.keys() & reserved:
        raise ValueError(f'Automatically derived SQLRec parameters: {sorted(params.keys() & reserved)}')
    if 'numeric_normalizer' in options:
        for feature in features:
            if feature.type in ('FLOAT', 'DOUBLE'):
                params.setdefault(f'column.{feature.name}.normalizer', options['numeric_normalizer'])
    if any(not isinstance(k, str) or not isinstance(v, (str, int, float)) for k, v in params.items()):
        raise ValueError('SQLRec parameters require string keys and scalar values')
    output = recipe['output']
    if kind == 'retrieval':
        if params.get('negative_sampling') == 'pool':
            params.setdefault('item_id_column', definition['dataset']['item_key'])
            if params['item_id_column'] not in {f.name for f in features if f.role == 'item'}:
                raise ValueError('Pool sampling requires item_id_column in the item tower')
        if set(output) != {'user_embedding', 'item_embedding'}:
            raise ValueError('Retrieval requires user_embedding and item_embedding outputs')
        if len(tasks) != 1 or {f.role for f in features} != {'user', 'item'}:
            raise ValueError('Retrieval requires one task and both user and item features')
        if type(params.get('output_dim')) is not int or params['output_dim'] <= 0:
            raise ValueError('Retrieval requires a positive output_dim')
    elif len(tasks) == 1 and set(output) == {'score'}:
        output = {tasks[0].id: output['score']}
    elif set(output) != {task.id for task in tasks}:
        raise ValueError(f'Output must map each task in {view} to its SQLRec column')
    return ModelConfig(recipe['name'], kind, recipe['model'], view, features, tasks, output, params)


def load_recipes(model, path=None):
    if path:
        return [read_recipe(path)]
    names = MODELS if model == 'all' else [model]
    return [read_recipe(PACKAGE / 'configs/models' / f'{name}.yaml') for name in names]


@dataclass
class Environment:
    endpoints: dict
    storage: str
    train_resources: dict
    service_resources: dict
    versions: dict
    hadoop: str
    kubectl: str


def environment():
    host = os.environ.get('NODE_IP')
    if not host:
        raise ValueError('Source deploy/env.sh first (NODE_IP is missing)')
    fs = os.environ.get('BENCH_FS_URI', '').rstrip('/')
    storage = os.environ.get('BENCH_STORAGE_ROOT', '')
    if not storage and not fs:
        for base, suffix in [('HADOOP_CONF_DIR', 'core-site.xml'), ('HADOOP_HOME', 'etc/hadoop/core-site.xml')]:
            path = Path(os.environ.get(base, '/nonexistent')) / suffix
            if path.is_file():
                for prop in ET.parse(path).getroot().findall('property'):
                    if prop.findtext('name') == 'fs.defaultFS':
                        fs = (prop.findtext('value') or '').rstrip('/')
    storage = storage or fs + '/model_quality'
    if '://' not in storage or storage.startswith('file:'):
        raise ValueError('Set BENCH_STORAGE_ROOT or BENCH_FS_URI to shared storage')
    address = f'[{host}]' if ':' in host and not host.startswith('[') else host
    endpoints = {
        'sqlrec': dict(host=host, port=int(os.environ.get('SQLREC_THRIFT_PORT', 30000)), auth='NOSASL'),
        'warehouse': dict(host=host, port=int(os.environ.get('KYUUBI_PORT', 30009)), auth='NONE', username='anonymous'),
        'api': dict(base_url=f'http://{address}:{os.environ.get("SQLREC_REST_PORT", 30001)}'),
        'milvus': dict(url=f'http://{address}:{os.environ.get("MILVUS_PORT", 30022)}', token_env='SQLREC_BENCH_MILVUS_TOKEN'),
    }
    if os.environ.get('AUTH_ENABLED', 'true').lower() == 'true':
        # Environment is serialized to environment.json. Store references only.
        credentials = dict(username_env='AUTH_USERNAME', password_env='AUTH_PASSWORD')
        endpoints['sqlrec'].update(auth='CUSTOM', **credentials)
        endpoints['api'].update(**credentials)
    namespace = os.environ.get('NAMESPACE', 'sqlrec')
    train = dict(NAMESPACE=namespace, pod_cpu_cores=int(os.environ.get('BENCH_TRAIN_CPU', 2)),
                 pod_memory=os.environ.get('BENCH_TRAIN_MEMORY', '4Gi'))
    service = dict(NAMESPACE=namespace, pod_cpu_cores=int(os.environ.get('BENCH_SERVICE_CPU', 1)),
                   pod_memory=os.environ.get('BENCH_SERVICE_MEMORY', '2Gi'))
    if min(train['pod_cpu_cores'], service['pod_cpu_cores']) <= 0:
        raise ValueError('CPU resources must be positive')
    version = os.environ.get('SQLREC_VERSION', '0.1.15') + '-cpu'
    versions = {name: os.environ.get(f'BENCH_{name.upper()}_VERSION', version) for name in ('tzrec', 'gbdt')}
    hadoop = os.environ.get('HADOOP_BIN') or str(Path(os.environ.get('HADOOP_HOME', '')) / 'bin/hadoop')
    return Environment(endpoints, storage.rstrip('/'), train, service, versions,
                       hadoop if os.environ.get('HADOOP_HOME') or os.environ.get('HADOOP_BIN') else 'hadoop',
                       os.environ.get('KUBECTL_BIN', 'kubectl'))
