"""Publish SQLRec APIs for ranking and two-tower retrieval against Milvus."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import threading
import time

import numpy as np
import pandas as pd
import requests

from .client import APIClient
from .common import literal
from .config import API_BATCH, ITEM_BATCH, RECALL_WORKERS, K, Feature
from .data import fields, options, records


def predict_ranking(dataset, config, services, resources, api, save_predictions=False):
    function = resources.name + '_score'
    columns = [Feature('row_id', 'STRING'), *config.features]
    result_columns = ['row_id', *config.output.values()]
    projection = ',\n    '.join(result_columns)
    # Pass row_id through the service. Batches may return in any order.
    resources.publish_api(function, [
        f'DEFINE INPUT TABLE observations ({fields(columns)})',
        f'CACHE TABLE scores AS\nCALL call_service({literal(services["scalar"])}, observations)',
        f'CACHE TABLE predictions AS\nSELECT\n    {projection}\nFROM scores',
        'RETURN predictions',
    ])

    observations = dataset.ranking_sample()
    predictions = []
    with resources.stage('predict'):
        for start in range(0, len(observations), API_BATCH):
            batch = observations.iloc[start:start + API_BATCH]
            rows = api.call(function, {'data': {'observations': records(batch[[f.name for f in columns]])}})
            if len(rows) != len(batch) or {row.get('row_id') for row in rows} != set(batch.row_id):
                raise ValueError('Batch prediction IDs are missing or duplicated')
            predictions.extend({key: row[key] for key in result_columns} for row in rows)

    if save_predictions:
        pd.DataFrame(predictions, columns=result_columns).to_parquet(resources.root / 'predictions.parquet', index=False)
    return observations, predictions


def predict_retrieval(dataset, config, services, resources, api, save_predictions=False):
    vector = resources.name + '_vectors'
    with resources.stage('item_load'):
        admin = IndexAdmin(resources.env.endpoints['milvus'])
        try:
            admin.create_table(resources, vector, config.parameters['output_dim'])
            load_items(dataset, config, services['item'], resources, api, vector)
            admin.wait_count(vector, len(dataset.items))
        finally:
            admin.session.close()

    function = resources.name + '_recall'
    columns = [Feature('query_id', 'STRING')] + [f for f in config.features if f.role == 'user']
    observed = dataset.definition['protocol']['candidate_scope'] == 'observed_only'
    resources.publish_api(function, recall_sql(columns, services['user'], config.output['user_embedding'],
                                              vector, len(dataset.items), observed))
    queries = query_inputs(dataset)
    with resources.stage('predict'):
        responses = predict_queries(queries, columns, observed, function, api.config)
    if save_predictions:
        # A null item/score row preserves the identity of an empty response.
        rows = [row for query_id, result in responses.items()
                for row in (result or [{'query_id': query_id, 'item_id': None, 'score': None}])]
        pd.DataFrame(rows, columns=['query_id', 'item_id', 'score']).to_parquet(resources.root / 'predictions.parquet', index=False)
    return queries, responses


def query_inputs(dataset):
    queries, observations = dataset.retrieval_sample()
    keys = dataset.definition['dataset']
    user, item, query = keys['user_key'], keys['item_key'], keys['query_key']
    task = dataset.definition['preparation']['primary_task']
    label = dataset.definition['tasks'][task]['column']
    protocol = dataset.definition['protocol']

    def grouped(frame, key):
        return frame.groupby(key)[item].agg(lambda values: sorted(set(values))).to_dict()

    targets = grouped(observations[observations[label] == 1], query)
    seen = grouped(dataset.train, user) if protocol['exclude_seen'] else {}
    allowed = grouped(observations, query) if protocol['candidate_scope'] == 'observed_only' else None
    inputs = []
    for row in records(queries):
        qid = row[query]
        entry = dict(query_id=qid, features={**row, 'query_id': qid},
                     seen=seen.get(row[user], []), targets=targets.get(qid, []))
        if allowed is not None:
            entry['allowed'] = allowed.get(qid, [])
        inputs.append(entry)
    return inputs


def load_items(dataset, config, service, resources, api, vector):
    loader = resources.name + '_load_items'
    features = [f for f in config.features if f.role == 'item']
    columns = [Feature('catalog_id', 'BIGINT'), Feature('mq_item_identity', 'STRING'), *features]
    embedding = config.output['item_embedding']
    resources.publish_api(loader, [
        f'DEFINE INPUT TABLE catalog_input ({fields(columns)})',
        f'CACHE TABLE catalog_emb AS\nCALL call_service({literal(service)}, catalog_input)',
        f"""INSERT INTO `{vector}`
SELECT
    catalog_id,
    mq_item_identity,
    {embedding}
FROM catalog_emb""",
        f'CACHE TABLE loaded AS\nSELECT catalog_id, {embedding} FROM catalog_emb',
        'RETURN loaded',
    ])

    item_key = dataset.definition['dataset']['item_key']
    for start in range(0, len(dataset.items), ITEM_BATCH):
        frame = dataset.items.iloc[start:start + ITEM_BATCH]
        rows = [{'catalog_id': index, 'mq_item_identity': row[item_key],
                 **{f.name: row[f.name] for f in features}}
                for index, row in enumerate(records(frame), start + 1)]
        # A timed-out insert may already have reached Milvus.
        vectors = api.call(loader, {'data': {'catalog_input': rows}}, retry=False)
        if len(vectors) != len(rows) or {r['catalog_id'] for r in vectors} != {r['catalog_id'] for r in rows}:
            raise ValueError('Missing or duplicate item embeddings')
        for row in vectors:
            raw = row[embedding]
            value = np.asarray(json.loads(raw) if isinstance(raw, str) else raw, dtype=float)
            if value.shape != (config.parameters['output_dim'],) or not np.isfinite(value).all():
                raise ValueError('Invalid item embedding dimensions/values')


def recall_sql(columns, service, embedding, vector, count, observed):
    statements = [f'DEFINE INPUT TABLE query_input ({fields(columns)})',
                  'DEFINE INPUT TABLE seen (item_id STRING)']
    if observed:
        statements.append('DEFINE INPUT TABLE allowed (item_id STRING)')
    # Fetch the entire catalog before candidate filters and deterministic tie breaking.
    statements.extend([
        f'CACHE TABLE q AS\nCALL call_service({literal(service)}, query_input)',
        f"""CACHE TABLE candidates AS
SELECT
    q.query_id,
    v.item_id,
    ip(q.{embedding}, v.embedding) AS score
FROM q
JOIN `{vector}` v ON 1 = 1
ORDER BY ip(q.{embedding}, v.embedding) DESC
LIMIT {max(K, count)}""",
    ])
    if observed:
        statements.append('CACHE TABLE eligible AS\nSELECT c.* FROM candidates c JOIN allowed a ON c.item_id = a.item_id')
    source = 'eligible' if observed else 'candidates'
    return [*statements,
            f"CACHE TABLE unseen AS\nCALL dedup({source}, seen, 'item_id', 'item_id')",
            f"""CACHE TABLE recommendations AS
SELECT
    query_id,
    item_id,
    unseen.score AS score
FROM unseen
ORDER BY unseen.score DESC, unseen.item_id
LIMIT {K}""",
            'RETURN recommendations']


def predict_queries(queries, columns, observed, function, api_config):
    """Independent per-query Top-K requests, with one HTTP session per worker."""
    local = threading.local()
    clients = []

    def initialize():
        local.api = APIClient(api_config)
        clients.append(local.api)

    def predict(query):
        data = {'query_input': [{f.name: query['features'][f.name] for f in columns}],
                'seen': [{'item_id': item} for item in query['seen']]}
        if observed:
            data['allowed'] = [{'item_id': item} for item in query['allowed']]
        return query['query_id'], local.api.call(function, {'data': data})

    try:
        with ThreadPoolExecutor(max_workers=RECALL_WORKERS, initializer=initialize) as pool:
            # map preserves input order, including queries with empty responses.
            return dict(pool.map(predict, queries))
    finally:
        for client in clients:
            client.close()


class IndexAdmin:
    """Milvus schema/count administration only. Embedding writes use public SQL."""
    def __init__(self, config):
        self.config = config
        self.session = requests.Session()

    def request(self, path, body):
        token = os.environ.get(self.config['token_env'], '')
        response = self.session.post(self.config['url'].rstrip('/') + '/v2/vectordb/' + path,
                                     headers={'Authorization': 'Bearer ' + token} if token else {}, json=body, timeout=30)
        response.raise_for_status()
        result = response.json()
        if result.get('code') != 0:
            raise ValueError(f'Milvus rejected {path} (code {result.get("code")})')
        return result.get('data')

    def provision(self, name, dimension):
        if name in self.request('collections/list', {}):
            raise ValueError('Collection name already exists')
        self.request('collections/create', {
            'collectionName': name,
            'schema': {'autoId': False, 'enabledDynamicField': False, 'fields': [
                {'fieldName': 'id', 'dataType': 'Int64', 'isPrimary': True},
                {'fieldName': 'item_id', 'dataType': 'VarChar', 'elementTypeParams': {'max_length': 512}},
                {'fieldName': 'embedding', 'dataType': 'FloatVector', 'elementTypeParams': {'dim': str(dimension)}}]},
            'indexParams': [{'fieldName': 'embedding', 'metricType': 'IP', 'indexName': 'embedding', 'indexType': 'FLAT'}]})

    def wait_count(self, name, expected):
        deadline = time.monotonic() + 120
        while True:
            data = self.request('entities/query', {'collectionName': name, 'filter': 'id >= 0',
                                                  'outputFields': ['count(*)'], 'consistencyLevel': 'Strong'})
            count = int(data[0]['count(*)'])
            if count == expected:
                return
            if count > expected or time.monotonic() >= deadline:
                raise ValueError(f'Catalog count is {count}, expected {expected}')
            time.sleep(1)

    def create_table(self, resources, name, dimension):
        self.provision(name, dimension)
        connector = dict(connector='milvus', url=self.config['url'], database='default', collection=name, token='')
        if os.environ.get(self.config['token_env']):
            connector['token'] = '{{env:' + self.config['token_env'] + '}}'
        resources.execute(f"""CREATE TABLE `{name}` (
    id BIGINT,
    item_id STRING,
    embedding ARRAY<DOUBLE>,
    PRIMARY KEY (id) NOT ENFORCED
)
WITH ({options(connector)})""")
