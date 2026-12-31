"""Select a model, train on the full data, predict, report and release services."""
from contextlib import closing
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
import argparse
import logging
import os
import signal
import time

import yaml

from .client import HS2Client
from .common import write_json
from .config import DATASETS, MODELS, PACKAGE, dataset_definition, environment, load_recipes, resolve_model
from .data import load_dataset, training_table
from .evaluate import ranking_metrics, retrieval_metrics, write_report
from .predict import predict_ranking, predict_retrieval
from .resources import model_session


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    model = parser.add_mutually_exclusive_group(required=True)
    model.add_argument('--model', choices=(*MODELS, 'all'))
    model.add_argument('--model-config', type=Path, help='SQLRec model YAML')
    parser.add_argument('--dataset', choices=(*DATASETS, 'all'), default='all')
    parser.add_argument('--full-eval', action='store_true', help='Use all valid rows/queries instead of a fixed sample')
    parser.add_argument('--save-predictions', action='store_true', help='Save one compact predictions.parquet per model')
    parser.add_argument('--data-root', type=Path, default=Path(os.environ.get('BENCH_DATA_ROOT', PACKAGE / 'data')))
    parser.add_argument('--output', type=Path, default=PACKAGE / 'runs', help='Parent directory for a new isolated run')
    parser.add_argument('--run-dir', type=Path, help='Exact new run directory (used by bin/test.sh -all)')
    args = parser.parse_args()
    try:
        recipes = load_recipes(args.model, args.model_config)
        if args.model_config:
            args.model = recipes[0]['name']
        names = DATASETS if args.dataset == 'all' else [args.dataset]
        plan = []
        for name in names:
            definition = dataset_definition(name)
            for recipe in recipes:
                config = resolve_model(recipe, definition)
                if config:
                    plan.append((definition, config))
        if not plan:
            selected = ', '.join(names)
            raise ValueError(f'{args.model} is unavailable on {selected}')
    except (OSError, KeyError, TypeError, ValueError, yaml.YAMLError) as error:
        parser.error(str(error))
    return args, plan


def create_run_directory(args, datasets):
    if getattr(args, 'run_dir', None) is not None:
        root = args.run_dir.resolve()
        root.mkdir(parents=True)
        return root
    dataset = datasets[0] if len(datasets) == 1 else 'all-datasets'
    model = 'all-models' if args.model == 'all' else args.model
    name = datetime.now().strftime('%Y-%m-%d_%H-%M-%S') + f'_{dataset}_{model}'
    if args.full_eval:
        name += '_full'
    if args.save_predictions:
        name += '_predictions'
    number = 1
    while True:
        root = args.output.resolve() / (name if number == 1 else f'{name}_{number}')
        try:
            root.mkdir(parents=True)
            return root
        except FileExistsError:
            number += 1


def run_model(dataset, config, resources, api, warehouse, save_predictions):
    if config.kind == 'retrieval' and len(dataset.items) > 16384:
        raise ValueError('This complete-catalog SQL recipe supports at most 16384 items')
    with resources.stage('training_input'):
        table = training_table(dataset, config.view, warehouse, resources.env)
        params = config.sql_parameters(dataset, resources.env)
        resolved = asdict(config)
        resolved['parameters'] = params
        if config.kind == 'retrieval':
            resolved['retrieval'] = {'score': 'inner_product'}
        write_json(resources.root / 'config.json', resolved)

    resources.define(config.features, config.tasks, params, dataset.definition)
    resources.train(table)
    checkpoints = resources.export(table, config.kind)
    services = resources.deploy(checkpoints)

    if config.kind == 'retrieval':
        queries, responses = predict_retrieval(dataset, config, services, resources, api, save_predictions)
        item_key = dataset.definition['dataset']['item_key']
        return retrieval_metrics(queries, responses, set(dataset.items[item_key]))

    observations, predictions = predict_ranking(dataset, config, services, resources, api, save_predictions)
    return ranking_metrics(observations, predictions, config.tasks, config.output)


def main():
    args, plan = arguments()
    datasets = list(dict.fromkeys(definition['id'] for definition, _ in plan))
    root = create_run_directory(args, datasets)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s',
                        handlers=[logging.FileHandler(root / 'run.log'), logging.StreamHandler()])
    results = [
        dict(dataset=definition['id'], model=config.name, tasks=[t.id for t in config.tasks],
             kind=config.kind, candidate_scope=definition.get('protocol', {}).get('candidate_scope'),
             status='NOT_EXECUTED')
        for definition, config in plan
    ]
    write_report(root, results, args.full_eval)
    write_json(root / 'config.json', dict(model=args.model, datasets=datasets, full_eval=args.full_eval,
                                         save_predictions=args.save_predictions, data_root=str(args.data_root.resolve())))
    active = results[0]
    dataset = None
    try:
        env = environment()
        write_json(root / 'environment.json', asdict(env))
        with closing(HS2Client(env.endpoints['warehouse']).connect()) as warehouse:
            for (definition, config), active in zip(plan, results):
                name = definition['id']
                if dataset is None or dataset.name != name:
                    logging.info('Loading and checking %s', name)
                    start = time.monotonic()
                    dataset = load_dataset(name, args.data_root, args.full_eval)
                    load_seconds = time.monotonic() - start
                active.update(data_version=dataset.manifest['fingerprint'], train_rows=len(dataset.train),
                              preparation_version=dataset.manifest['preparation_version'],
                              stage_seconds={'load': load_seconds})
                with model_session(env, root / name / config.name, active) as (resources, api):
                    active['metrics'] = run_model(dataset, config, resources, api, warehouse, args.save_predictions)
                active['status'] = 'COMPLETED'
                logging.info('%s/%s completed in %.1fs', name, config.name, active['seconds'])
                write_report(root, results, args.full_eval)
    except BaseException as error:
        active['status'] = 'FAILED'
        active.setdefault('error', f'{type(error).__name__}: {error}')
        if active.get('cleanup_error') and active['cleanup_error'] != str(error):
            active['error'] += '; cleanup: ' + active['cleanup_error']
        logging.error('%s', active['error'])
        return 130 if isinstance(error, KeyboardInterrupt) else 1
    finally:
        write_report(root, results, args.full_eval)
        logging.info('Report: %s', root / 'summary.md')
    return 0


if __name__ == '__main__':
    def interrupted(signum, frame):
        raise KeyboardInterrupt(f'Interrupted by signal {signum}')
    signal.signal(signal.SIGTERM, interrupted)
    raise SystemExit(main())
