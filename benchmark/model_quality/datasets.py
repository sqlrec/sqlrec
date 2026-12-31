"""Raw input readers and holdout rules for the four built-in datasets."""
import ast
from pathlib import Path

import numpy as np
import pandas as pd

from .common import binary, digest, require_columns, stable_id
from .prepare import (finish_dataset, load_preparation_config, preparation_seed, save_dataset,
                      split_percentages, string_ids, write_frame, write_training_views)


def split_ratings(frame, protocol, seed=None, split_percent=None):
    if seed is None or split_percent is None:
        config, _ = load_preparation_config('movielens100k')
        seed = preparation_seed(config, seed)
        split_percent = config['preparation']['parameters']['split_percent'] if split_percent is None else split_percent
    train_end, valid_end = split_percentages(split_percent)
    frame = frame.copy()
    if frame.duplicated(['user_id', 'video_id']).any():
        raise ValueError('Duplicate rated user/item pairs')
    if protocol == 'pair':
        buckets = np.array([int(stable_id('pair-split', seed, u, v)[:16], 16) % 100
                            for u, v in frame[['user_id', 'video_id']].itertuples(index=False, name=None)])
        frame['split'] = np.where(buckets < train_end, 'train', np.where(buckets < valid_end, 'valid', 'test'))
    elif protocol == 'user-time':
        frame = frame.sort_values(['user_id', 'time_ms', 'video_id'], kind='stable')
        # Keep co-timestamp rating groups together, including boundary ties.
        frame['split'] = 'train'
        for _, group in frame.groupby('user_id', sort=False):
            times = np.sort(group.time_ms.to_numpy())
            b1, b2 = times[int(len(times) * train_end / 100)], times[int(len(times) * valid_end / 100)]
            frame.loc[group.index, 'split'] = np.where(group.time_ms < b1, 'train', np.where(group.time_ms < b2, 'valid', 'test'))
    else:
        raise ValueError('Unknown split protocol')
    return frame


def prepare_movielens(raw, output):
    """MovieLens preference labels; pair and per-user chronological holdouts."""
    raw = Path(raw)
    config, metadata = load_preparation_config('movielens100k')
    parameters, source = config['preparation']['parameters'], config['source']
    seed = preparation_seed(config, None)
    protocol = parameters['protocol']
    threshold = parameters['positive_threshold']
    if not np.isfinite(threshold) or not 1 < threshold <= 5:
        raise ValueError('Rating preference threshold must be finite and in (1, 5]')
    ratings_path, items_path = raw / source['files']['ratings'], raw / source['files']['items']
    frame = pd.read_csv(ratings_path, sep='\t', names=['user_id', 'video_id', 'rating', 'timestamp'],
                        dtype={'user_id': str, 'video_id': str})
    movies = pd.read_csv(items_path, sep='|', encoding='latin-1', header=None, dtype={0: str})
    if len(frame) != parameters['expected_rows'] or frame.user_id.nunique() != parameters['expected_users'] or movies[0].nunique() != parameters['expected_items']:
        raise ValueError('Unexpected configured MovieLens dimensions')
    if not frame.rating.isin([1, 2, 3, 4, 5]).all():
        raise ValueError('Invalid rating')
    frame['row_id'] = [stable_id('ml100k', u, v) for u, v in frame[['user_id', 'video_id']].itertuples(index=False, name=None)]
    frame['label'] = frame.rating.ge(threshold).astype('int32')
    frame['time_ms'] = frame.timestamp.astype('int64') * 1000
    frame['tab'], frame['source'] = '0', 'rated'
    frame = split_ratings(frame, protocol, seed, parameters['split_percent'])
    items = pd.DataFrame({'video_id': movies[0], 'eligible': True, 'eligibility_reason': 'official-catalog'})
    genres = parameters['genres']
    if movies.shape[1] - 5 != len(genres):
        raise ValueError('Movie metadata genre columns differ from configured genres')
    items['tag'] = [[genres[j] for j in range(len(genres)) if row[j]]
                    for row in movies.iloc[:, 5:].itertuples(index=False, name=None)]
    columns = ['row_id', 'user_id', 'video_id', 'rating', 'tab', 'source', 'time_ms', 'label']
    train = frame.loc[frame.split.eq('train'), columns]
    splits = {s: {'rated': frame.loc[frame.split.eq(s), columns]} for s in ('valid', 'test')}
    manifest = {'dataset': config['name'], 'protocol': 'movielens-' + protocol + '-full-catalog',
                'candidate_scope': config['protocol']['candidate_scope'],
                'split_seed': seed, 'split_percent': parameters['split_percent'], 'positive_threshold': threshold,
                'source_spec': source, **metadata,
                'raw_files': {path.name: digest(path) for path in (ratings_path, items_path)},
                'label_semantics': f'rating >= {threshold}; lower ratings are observed negatives, not CTR',
                'split_description': 'pair hash' if protocol == 'pair' else 'per-user chronological; boundary timestamp ties stay together; no global cutoff',
                'exclude_seen_required': True, 'ignored_features': ['demographics', 'full-data aggregates']}
    return save_dataset(output, train, splits, items, manifest, config, temporal=(protocol == 'user-time'), seed=seed)


def prepare_kuairand(raw, output):
    """KuaiRand-Pure: temporal holdout, frozen profiles, real exposure negatives."""
    raw = Path(raw)
    config, metadata = load_preparation_config('kuairand')
    spec = config['preparation']['parameters']
    source_spec = config['source']
    seed = preparation_seed(config, None)
    files = [(source_spec['files'][role], source) for role, source in spec['log_sources'].items()]
    if not files or any(source not in ('standard', 'random') for _, source in files):
        raise ValueError('KuaiRand log_sources must declare standard/random input roles')
    logs, duplicate_count, inputs = [], 0, {}
    for name, source in files:
        frame = pd.read_csv(raw / name, dtype={'user_id': str, 'video_id': str, 'tab': str})
        inputs[name] = digest(raw / name)
        require_columns(frame, ['user_id', 'video_id', 'tab', 'date', 'time_ms', 'is_click', 'long_view', 'is_rand'])
        if not (frame.is_rand == (1 if source == 'random' else 0)).all():
            raise ValueError(f'Unexpected is_rand in {name}')
        before = len(frame)
        frame = frame.drop_duplicates().copy()
        duplicate_count += before - len(frame)
        string_ids(frame, ['user_id', 'video_id', 'tab'])
        frame['label'] = binary(frame.is_click)
        frame['long_view'] = binary(frame.long_view)
        frame['date'] = pd.to_numeric(frame.date, errors='raise').astype('int64')
        frame['time_ms'] = pd.to_numeric(frame.time_ms, errors='raise').astype('int64')
        if (frame.time_ms <= 0).any():
            raise ValueError('time_ms must be positive')
        frame['source'] = source
        # Retain distinct repeat events; remove only exact duplicated export rows.
        frame['row_id'] = [stable_id(name, i) for i in frame.index]
        logs.append(frame[['row_id', 'user_id', 'video_id', 'tab', 'time_ms', 'date', 'label', 'long_view', 'source']])
    events = pd.concat(logs, ignore_index=True)
    # Logged dates have delayed-reporting overlap near midnight. Keep date windows,
    # purge the preceding window at each minimum timestamp; never guess a timezone.
    ranges = events.groupby('date').time_ms.agg(['min', 'max']).sort_index()
    valid_start = int(events.loc[events.date.between(*spec['valid_dates']), 'time_ms'].min())
    test_start = int(events.loc[events.date.between(*spec['test_dates']), 'time_ms'].min())
    def in_dates(bounds):
        return events.date.between(*bounds)
    train_mask = in_dates(spec['train_dates']) & (events.source == 'standard')
    purged_train = int((train_mask & (events.time_ms >= valid_start)).sum())
    purged_valid = int((in_dates(spec['valid_dates']) & (events.time_ms >= test_start)).sum())
    train = events.loc[train_mask & (events.time_ms < valid_start)].copy()
    seen_before = set(train.video_id)
    metadata_path = raw / source_spec['files']['items']
    items = pd.read_csv(metadata_path, dtype={'video_id': str, 'author_id': str})
    inputs[metadata_path.name] = digest(metadata_path)
    require_columns(items, ['video_id', 'author_id', 'tag', 'video_duration', 'upload_dt'])
    string_ids(items, ['video_id'])
    items['author_id'] = items.author_id.fillna(config['preparation']['defaults']['author_id']).astype(str)
    items['tag'] = items.tag.fillna('').map(lambda t: sorted(set(str(t).split(','))) if str(t) else [])
    durations = pd.to_numeric(items.video_duration, errors='coerce') / 1000
    if (durations.dropna() < 0).any() or np.isinf(durations).any():
        raise ValueError('Invalid static video duration')
    items['duration_s'] = durations.fillna(0).astype('float32')
    uploaded = pd.to_datetime(items.upload_dt, errors='coerce')
    cutoff = pd.to_datetime(str(spec['candidate_cutoff']))
    items['eligible'] = (uploaded < cutoff) | (uploaded.isna() & items.video_id.isin(seen_before))
    items['eligibility_reason'] = np.where(uploaded.notna(), np.where(uploaded < cutoff, 'uploaded_before_cutoff', 'uploaded_later'),
                                         np.where(items.video_id.isin(seen_before), 'seen_before_cutoff', 'unknown_availability'))
    items = items[['video_id', 'author_id', 'tag', 'duration_s', 'eligible', 'eligibility_reason']]
    splits = {split: {source: events.loc[in_dates(spec[f'{split}_dates']) & (events.source == source)
                                       & ((events.time_ms < test_start) if split == 'valid' else True)].copy()
                      for source in ('standard', 'random')} for split in ('valid', 'test')}
    manifest = {'dataset': config['name'], 'protocol': 'temporal-frozen-profile-full-pool',
                'candidate_scope': config['protocol']['candidate_scope'], 'source_spec': source_spec, **metadata,
                'raw_files': inputs, 'exact_duplicate_rows_removed': duplicate_count,
                'candidate_eligible': int(items.eligible.sum()), 'candidate_ineligible': int((~items.eligible).sum()),
                'candidate_reasons': {str(k): int(v) for k, v in items.eligibility_reason.value_counts().items()},
                'temporal_boundary_audit': {'valid_start_time_ms': valid_start, 'test_start_time_ms': test_start,
                    'purged_train_rows_before_cohort': purged_train, 'purged_valid_rows_before_cohort': purged_valid,
                    'overlapping_logged_dates': int((ranges['min'].iloc[1:].to_numpy() <= ranges['max'].iloc[:-1].to_numpy()).sum())},
                'ignored_features': ['user_features snapshot', 'video_features_statistic', 'post-exposure feedback']}
    return save_dataset(output, train, splits, items, manifest, config, temporal=True, seed=seed)


def prepare_kuairec(raw, output):
    """KuaiRec small_matrix: deterministic pair holdout, never implicit negatives."""
    raw = Path(raw)
    config, metadata = load_preparation_config('kuairec')
    spec, source_spec = config['preparation']['parameters'], config['source']
    seed = preparation_seed(config, None)
    threshold = spec['positive_threshold']
    train_end, valid_end = split_percentages(spec['split_percent'])
    if not np.isfinite(threshold) or threshold <= 0:
        raise ValueError('Preference threshold must be positive and finite')
    matrix_path, categories_path = raw / source_spec['files']['matrix'], raw / source_spec['files']['categories']
    frame = pd.read_csv(matrix_path, dtype={'user_id': str, 'video_id': str})
    require_columns(frame, ['user_id', 'video_id', 'timestamp', 'watch_ratio', 'video_duration'])
    string_ids(frame, ['user_id', 'video_id'])
    missing_timestamps = int(frame.timestamp.isna().sum())
    # Official small_matrix contains feedback with no time/date. Pair holdout
    # needs no temporal boundary; retain its real labels with an audited sentinel.
    frame['timestamp_missing'] = frame.timestamp.isna()
    frame['timestamp'] = frame.timestamp.fillna(0)
    for col in ('timestamp', 'watch_ratio', 'video_duration'):
        frame[col] = pd.to_numeric(frame[col], errors='raise')
        if not np.isfinite(frame[col]).all() or (frame[col] < 0).any():
            raise ValueError(f'Invalid {col}')
    original_rows = len(frame)
    # Feedback must not choose rows or metadata: held-out labels cannot change
    # training features. Resolve timestamp ties with static fields only.
    frame = frame.sort_values(['timestamp_missing', 'timestamp', 'video_duration', 'user_id', 'video_id'],
                              kind='stable').drop_duplicates(['user_id', 'video_id']).copy()
    frame['row_id'] = [stable_id('kuairec-pair', u, v) for u, v in frame[['user_id', 'video_id']].itertuples(index=False, name=None)]
    buckets = np.array([int(stable_id('pair-split', seed, u, v)[:16], 16) % 100
                        for u, v in frame[['user_id', 'video_id']].itertuples(index=False, name=None)])
    frame['split'] = np.where(buckets < train_end, 'train', np.where(buckets < valid_end, 'valid', 'test'))
    frame['label'] = (frame.watch_ratio > threshold).astype('int32')
    frame['time_ms'] = (frame.timestamp * 1000).astype('int64')
    frame['tab'], frame['source'] = '0', 'observed'
    categories = pd.read_csv(categories_path, dtype={'video_id': str})
    require_columns(categories, ['video_id', 'feat'])
    def tags(value):
        decoded = ast.literal_eval(value) if isinstance(value, str) else value
        if not isinstance(decoded, list):
            raise ValueError('item_categories feat must be a list')
        return sorted(set(map(str, decoded)))
    categories['tag'] = categories.feat.map(tags)
    # Static duration; no aggregate user/item statistics from held-out pairs.
    items = frame.drop_duplicates('video_id')[['video_id', 'video_duration']].copy()
    items = items.merge(categories[['video_id', 'tag']], on='video_id', how='left', validate='one_to_one')
    items['tag'] = items.tag.map(lambda t: t if isinstance(t, list) else [])
    items['author_id'] = config['preparation']['defaults']['author_id']
    items['duration_s'] = (items.video_duration / 1000).astype('float32')
    items['eligible'], items['eligibility_reason'] = True, 'observed-pair-holdout'
    items = items.drop(columns='video_duration')
    columns = ['row_id', 'user_id', 'video_id', 'tab', 'time_ms', 'timestamp_missing', 'label', 'source']
    train = frame.loc[frame.split == 'train', columns].copy()
    splits = {split: {'observed': frame.loc[frame.split == split, columns].copy()} for split in ('valid', 'test')}
    manifest = {'dataset': config['name'], 'protocol': 'held-out-preference-observed-candidates',
                'candidate_scope': config['protocol']['candidate_scope'], 'source_spec': source_spec, **metadata,
                'split_seed': seed, 'split_percent': spec['split_percent'], 'positive_threshold': threshold,
                'raw_files': {p.name: digest(p) for p in (matrix_path, categories_path)},
                'missing_timestamps': missing_timestamps, 'missing_timestamp_policy': 'retained; time_ms=0 sentinel; pair holdout only',
                'repeat_pairs_removed': original_rows - len(frame),
                'ignored_features': ['big_matrix', 'full-matrix statistics', 'user snapshot', 'missing pairs']}
    return save_dataset(output, train, splits, items, manifest, config, temporal=False, seed=seed)


def prepare_criteo(raw, output):
    """Criteo CTR holdout; identical feature rows always stay in the same split."""
    config, metadata = load_preparation_config('criteo1m')
    source, parameters = config['source'], config['preparation']['parameters']
    seed = preparation_seed(config, None)
    output = Path(output)
    if (output / 'manifest.json').exists():
        raise FileExistsError(f'Prepared dataset already exists: {output}')
    path = Path(raw) / source['files']['observations']
    frame = pd.read_csv(path, dtype=str, keep_default_na=False)
    numeric = [f'intCol_{i}' for i in range(13)]
    categorical = [f'catCol_{i}' for i in range(26)]
    if list(frame.columns) != ['target', *numeric, *categorical] or len(frame) != parameters['expected_rows']:
        raise ValueError('Unexpected configured Criteo columns or row count')
    frame.columns = ['label', *[f'i{i}' for i in range(1, 14)], *[f'c{i}' for i in range(1, 27)]]
    frame['label'] = binary(pd.to_numeric(frame.label, errors='raise')).astype('int32')
    features = list(frame.columns[1:])
    for name in features:
        if config['columns'][name]['type'] == 'FLOAT':
            frame[name] = pd.to_numeric(frame[name].replace('', '0'), errors='raise').astype('float32')
            if not np.isfinite(frame[name]).all():
                raise ValueError(f'Nonfinite Criteo feature: {name}')
        else:
            frame[name] = frame[name].replace('', '__MISSING__')
    # Hash only model inputs, never labels or row positions, for duplicate grouping.
    frame['feature_id'] = [stable_id('criteo-features', seed, *row)
                           for row in frame[features].itertuples(index=False, name=None)]
    frame['row_id'] = [stable_id('criteo-row', source['version'], i) for i in range(len(frame))]
    buckets = np.array([int(value[:16], 16) % 100 for value in frame.feature_id])
    train_end, valid_end = split_percentages(parameters['split_percent'])
    splits = np.where(buckets < train_end, 'train', np.where(buckets < valid_end, 'valid', 'test'))
    manifest = {'dataset': config['name'], 'protocol': 'feature-hash-holdout',
                'split_seed': seed, 'split_percent': parameters['split_percent'],
                'label_semantics': 'observed click target=1', 'source_spec': source,
                'raw_files': {path.name: digest(path)}, 'splits': {}, 'audit': {}, **metadata}
    for split in ('train', 'valid', 'test'):
        part = frame.loc[splits == split].copy()
        if part.empty or part.label.nunique() != 2:
            raise ValueError(f'Criteo {split} must contain both label classes')
        if split == 'train':
            part = part.sample(frac=1, random_state=seed).reset_index(drop=True)
            write_training_views(output, part, config, manifest)
        filename = f'{split}.parquet'
        write_frame(output / filename, part, config)
        manifest['splits'][split] = [filename]
        manifest['audit'][split] = {'rows': len(part), 'positive_rate': float(part.label.mean()),
                                    'unique_feature_rows': int(part.feature_id.nunique())}
    return finish_dataset(output, manifest, config, seed)


DATASET_PREPARERS = {
    'movielens100k': prepare_movielens,
    'kuairand': prepare_kuairand,
    'kuairec': prepare_kuairec,
    'criteo1m': prepare_criteo,
}
