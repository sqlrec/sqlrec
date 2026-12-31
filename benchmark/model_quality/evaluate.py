"""Validate prediction coverage, calculate quality metrics and write the run report."""
from pathlib import Path
import math

import numpy as np

from .common import binary, finite, write_json
from .config import K


def binary_metrics(labels, probabilities):
    labels = binary(labels)
    scores = np.asarray(probabilities, dtype=float)
    if not len(labels) or scores.shape != labels.shape or not np.isfinite(scores).all():
        raise ValueError('Predictions must be finite and aligned with nonempty labels')
    if (scores < 0).any() or (scores > 1).any():
        raise ValueError('Binary predictions must be probabilities in [0, 1]')
    # Equal scores share a rank: positive/negative ties contribute half a win.
    order = np.argsort(scores, kind='stable')
    starts = np.flatnonzero(np.r_[True, scores[order][1:] != scores[order][:-1]])
    positive = np.add.reduceat(labels[order].astype(float), starts)
    negative = np.add.reduceat(1.0 - labels[order], starts)
    p, n = positive.sum(), negative.sum()
    auc = float(np.sum(positive * (np.cumsum(negative) - .5 * negative)) / (p * n)) if p and n else None
    clipped = np.clip(scores, 1e-15, 1 - 1e-15)
    logloss = float(-np.mean(labels * np.log(clipped) + (1 - labels) * np.log1p(-clipped)))
    return {'auc': auc, 'logloss': logloss, 'rows': len(labels),
            'positive_rate': float(labels.mean()), 'auc_reason': None if p and n else 'single_class'}


def ranking_metrics(observations, predictions, tasks, outputs):
    expected = list(observations.row_id)
    ids = [row.get('row_id') for row in predictions]
    if len(set(expected)) != len(expected) or len(set(ids)) != len(ids) or set(ids) != set(expected):
        raise ValueError('Predictions must exactly cover unique observation IDs')
    by_id = {row['row_id']: row for row in predictions}
    return {task.id: binary_metrics(observations[task.column],
                                   [by_id[row_id].get(outputs[task.id]) for row_id in expected])
            for task in tasks}


def retrieval_metrics(queries, responses, catalog):
    expected = {query['query_id']: query for query in queries}
    if len(expected) != len(queries) or set(responses) != set(expected):
        raise ValueError('Missing or unexpected query responses, including empty lists')
    recalls, ndcgs = [], []
    empty, short = 0, 0
    for query_id, query in expected.items():
        rows = responses[query_id]
        items = [row.get('item_id') for row in rows]
        seen = set(query['seen'])
        pool = catalog & set(query['allowed']) if 'allowed' in query else catalog
        if len(set(items)) != len(items) or any(item not in pool or item in seen for item in items):
            raise ValueError('Duplicate, ineligible or seen recommendations')
        if any(row.get('query_id') != query_id or not finite(row.get('score')) for row in rows):
            raise ValueError('Invalid query identity or score')
        if len(rows) > K or any(rows[i]['score'] < rows[i + 1]['score'] for i in range(len(rows) - 1)):
            raise ValueError('Recommendations must be score-ordered Top-K')
        empty += not rows
        short += len(rows) < min(K, len(pool - seen))
        targets = set(query['targets'])
        if not targets:
            continue
        hits = [int(item in targets) for item in items]
        recalls.append(sum(hits) / len(targets))
        ideal = sum(1 / math.log2(i + 2) for i in range(min(K, len(targets))))
        ndcgs.append(sum(hit / math.log2(i + 2) for i, hit in enumerate(hits)) / ideal)
    return {'recall_at_50': float(np.mean(recalls)) if recalls else None,
            'ndcg_at_50': float(np.mean(ndcgs)) if ndcgs else None,
            'queries': len(queries), 'positive_queries': len(recalls),
            'zero_positive_queries': len(queries) - len(recalls), 'empty_lists': int(empty), 'short_lists': int(short)}


def number(value):
    return 'N/A' if value is None else f'{value:.4f}'


def write_report(root, results, full_eval):
    root = Path(root)
    write_json(root / 'results.json', {'evaluation': 'full' if full_eval else 'sampled', 'results': results})
    lines = ['# Model quality', '', f'Evaluation: {"full valid" if full_eval else "fixed valid sample"}; training: full train.',
             '']
    for kind in ('ranking', 'retrieval'):
        selected = [result for result in results if result['kind'] == kind]
        if not selected:
            continue
        if kind == 'ranking':
            lines.extend(['| Dataset / task | Model | AUC ↑ | LogLoss ↓ | Rows | Seconds | Status |',
                          '| --- | --- | --- | --- | --- | --- | --- |'])
        else:
            lines.extend(['| Dataset / candidates | Model | Recall@50 ↑ | NDCG@50 ↑ | Queries | Seconds | Status |',
                          '| --- | --- | --- | --- | --- | --- | --- |'])
        for result in selected:
            metrics = result.get('metrics', {})
            if kind == 'retrieval':
                metrics = {'retrieval': metrics}
            elif not metrics:
                metrics = {task: {} for task in result['tasks']}
            for task, values in metrics.items():
                label = result['candidate_scope'] if kind == 'retrieval' else task
                primary, secondary, count = ('recall_at_50', 'ndcg_at_50', 'queries') if kind == 'retrieval' else ('auc', 'logloss', 'rows')
                lines.append(f'| {result["dataset"]} / {label} | {result["model"]} | {number(values.get(primary))} | '
                             f'{number(values.get(secondary))} | {values.get(count, "—")} | '
                             f'{result.get("seconds", 0):.1f} | {result["status"]} |')
        lines.append('')
    stages = ('train', 'export', 'deploy', 'item_load', 'predict', 'cleanup')
    if any(r.get('stage_seconds') for r in results):
        lines.extend(['## Stage times in seconds', '',
                      '| Model | Dataset | Train | Export | Deploy | Item load | Predict | Cleanup |',
                      '| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |'])
        for result in results:
            times = result.get('stage_seconds', {})
            cells = [f'{times[s]:.2f}' if s in times else 'N/A' for s in stages]
            lines.append('| ' + ' | '.join([result['model'], result['dataset'], *cells]) + ' |')
        lines.append('')

    for result in results:
        notes = []
        if result['kind'] == 'ranking':
            for task, values in result.get('metrics', {}).items():
                notes.append(f'{task} positive rate {values["positive_rate"]:.1%}')
                if values.get('auc_reason'):
                    notes.append(f'{task}: AUC N/A ({values["auc_reason"]})')
        elif result.get('metrics'):
            values = result['metrics']
            notes.append(f'{values["positive_queries"]}/{values["queries"]} positive queries')
            if values['empty_lists'] or values['short_lists']:
                notes.append(f'{values["empty_lists"]} empty lists, {values["short_lists"]} short lists')
        if result.get('error'):
            notes.append(result['error'].replace('\n', ' ')[:400])
        if notes:
            lines.append(f'- {result["dataset"]}/{result["model"]}: ' + '; '.join(notes))
    (root / 'summary.md').write_text('\n'.join(lines) + '\n')
