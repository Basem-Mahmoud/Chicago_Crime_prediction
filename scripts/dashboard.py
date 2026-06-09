"""
Part 06 — CIT652 Project Dashboard
Chicago Crime Incidents: Predictive Analytics & Real-Time Stream Processing

Run:
    conda activate cit652
    python scripts/dashboard.py
    Open: http://localhost:8050
"""
import os
import base64
import glob

import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
from dash import Dash, html, dcc, dash_table
import dash_bootstrap_components as dbc

# ── Paths ────────────────────────────────────────────────────────────────────
BASE   = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIGS   = os.path.join(BASE, 'outputs', 'figures')
MODELS = os.path.join(BASE, 'outputs', 'models')
DATA   = os.path.join(BASE, 'data')
STREAM = os.path.join(BASE, 'outputs', 'streaming')


# ── Helpers ──────────────────────────────────────────────────────────────────
def img(filename):
    path = os.path.join(FIGS, filename)
    if not os.path.exists(path):
        return html.P(f'[figure not found: {filename}]', style={'color': 'red'})
    with open(path, 'rb') as f:
        data = base64.b64encode(f.read()).decode()
    return html.Img(src=f'data:image/png;base64,{data}',
                    style={'width': '100%', 'border-radius': '6px'})


def card(title, *children, color='primary'):
    return dbc.Card([
        dbc.CardHeader(html.H5(title, className='mb-0')),
        dbc.CardBody(list(children)),
    ], className='mb-4 shadow-sm')


# ── Data ─────────────────────────────────────────────────────────────────────
clf_results = pd.read_csv(os.path.join(MODELS, 'classification_results.csv'))
clf_results = clf_results.round(4)

cluster_profiles = pd.read_csv(os.path.join(DATA, 'cluster_profiles.csv'))
cluster_profiles['arrest_pct']   = (cluster_profiles['arrest_rate']   * 100).round(1)
cluster_profiles['domestic_pct'] = (cluster_profiles['domestic_rate'] * 100).round(1)
cluster_profiles['night_pct']    = (cluster_profiles['night_rate']    * 100).round(1)

# Cluster label annotations
def cluster_label(row):
    if row['night_rate'] >= 0.9:
        return f"C{row['cluster']}: Nighttime incidents"
    if row['domestic_rate'] >= 0.9:
        return f"C{row['cluster']}: Domestic {'+ arrests' if row['arrest_rate'] > 0.5 else ''}"
    if row['arrest_rate'] >= 0.9:
        return f"C{row['cluster']}: High-arrest crimes"
    return f"C{row['cluster']}: General daytime incidents"

cluster_profiles['label'] = cluster_profiles.apply(cluster_label, axis=1)

# Streaming results — load all completed .jsonl parts (FileSink writes into dated subdirs)
import json as _json
stream_df = None
_stream_parts = [
    f for f in glob.glob(os.path.join(STREAM, 'window_results', '**', '*.jsonl'), recursive=True)
    if not os.path.basename(f).startswith('.')          # skip .inprogress files
]
if _stream_parts:
    try:
        _rows = []
        for _f in _stream_parts:
            with open(_f) as _fp:
                for _line in _fp:
                    _line = _line.strip()
                    if _line:
                        _rows.append(_json.loads(_line))
        if _rows:
            stream_df = pd.DataFrame(_rows)
            stream_df['window_start'] = pd.to_datetime(stream_df['window_start'])
            stream_df = stream_df.sort_values('window_start')
    except Exception:
        pass


# ── Classification Figures ───────────────────────────────────────────────────
metrics = ['Accuracy', 'Precision', 'Recall', 'F1', 'ROC-AUC']
clf_bar = go.Figure()
colors  = ['#3498db', '#e74c3c', '#2ecc71', '#f39c12', '#9b59b6']
for metric, color in zip(metrics, colors):
    clf_bar.add_trace(go.Bar(name=metric, x=clf_results['Model'],
                             y=clf_results[metric], marker_color=color))
clf_bar.update_layout(barmode='group', title='Model Metrics Comparison',
                      yaxis=dict(range=[0, 1.1]), template='plotly_white',
                      legend=dict(orientation='h', y=-0.2))

# Best model highlight
best_model = clf_results.loc[clf_results['F1'].idxmax(), 'Model']

# ── Cluster Figures ──────────────────────────────────────────────────────────
cluster_size_fig = px.bar(
    cluster_profiles, x='label', y='size',
    title='Cluster Sizes', color='label',
    labels={'size': 'Incidents', 'label': ''},
    template='plotly_white'
)
cluster_size_fig.update_layout(showlegend=False, xaxis_tickangle=-20)

cluster_rates_fig = px.bar(
    cluster_profiles.melt(id_vars=['label'], value_vars=['arrest_pct', 'domestic_pct', 'night_pct'],
                          var_name='Rate', value_name='Percent'),
    x='label', y='Percent', color='Rate', barmode='group',
    title='Arrest / Domestic / Night Rate by Cluster (%)',
    labels={'label': '', 'Percent': '%'},
    template='plotly_white',
    color_discrete_map={'arrest_pct': '#e74c3c', 'domestic_pct': '#e67e22', 'night_pct': '#2c3e50'}
)
cluster_rates_fig.update_layout(xaxis_tickangle=-20)


# ── App Layout ───────────────────────────────────────────────────────────────
app = Dash(__name__, external_stylesheets=[dbc.themes.FLATLY])
app.title = 'CIT652 — Chicago Crime Analytics'

NAVBAR = dbc.NavbarSimple(
    brand='CIT652 — Chicago Crime Incidents: Predictive Analytics & Stream Processing',
    brand_href='#', color='primary', dark=True, className='mb-4'
)

TAB_EDA = dbc.Tab(label='EDA', tab_id='eda', children=[
    dbc.Row([
        dbc.Col(card('Top 15 Crime Types',         img('01_crime_types.png')),         md=12),
    ]),
    dbc.Row([
        dbc.Col(card('Arrest Distribution',         img('02_arrest_distribution.png')), md=6),
        dbc.Col(card('Domestic Distribution',        img('03_domestic_distribution.png')), md=6),
    ]),
    dbc.Row([
        dbc.Col(card('Incidents by Hour',            img('04_incidents_by_hour.png')),  md=6),
        dbc.Col(card('Incidents by Day of Week',     img('05_incidents_by_dow.png')),   md=6),
    ]),
    dbc.Row([
        dbc.Col(card('Incidents by Month',           img('06_incidents_by_month.png')), md=6),
        dbc.Col(card('Hour × Day Heatmap',           img('07_heatmap_dow_hour.png')),   md=6),
    ]),
    dbc.Row([
        dbc.Col(card('Top Districts',                img('08_top_districts.png')),      md=6),
        dbc.Col(card('Top Community Areas',          img('09_top_community_areas.png')), md=6),
    ]),
    dbc.Row([
        dbc.Col(card('Arrest Rate by Crime Type',   img('10_arrest_by_crime_type.png')), md=12),
    ]),
])

TAB_CLF = dbc.Tab(label='Classification', tab_id='clf', children=[
    dbc.Row([
        dbc.Col(dbc.Alert(
            f'Best model by F1-score: {best_model}',
            color='success', className='mb-3'
        ), md=12),
    ]),
    dbc.Row([
        dbc.Col(card('Model Metrics Comparison', dcc.Graph(figure=clf_bar)), md=12),
    ]),
    dbc.Row([
        dbc.Col(card('Metrics Table', dash_table.DataTable(
            data=clf_results.to_dict('records'),
            columns=[{'name': c, 'id': c} for c in clf_results.columns],
            style_cell={'textAlign': 'center', 'padding': '8px'},
            style_header={'backgroundColor': '#2c3e50', 'color': 'white', 'fontWeight': 'bold'},
            style_data_conditional=[{
                'if': {'filter_query': f'{{Model}} = "{best_model}"'},
                'backgroundColor': '#d5f5e3', 'fontWeight': 'bold'
            }],
        )), md=12),
    ]),
    dbc.Row([
        dbc.Col(card('Feature Importance (Random Forest)', img('12_feature_importance.png')), md=12),
    ]),
])

TAB_CLUSTER = dbc.Tab(label='Clustering', tab_id='cluster', children=[
    dbc.Row([
        dbc.Col(card('Silhouette Score vs k',  img('13_silhouette_scores.png')),  md=6),
        dbc.Col(card('Cluster Profiles Overview', img('14_cluster_profiles.png')), md=6),
    ]),
    dbc.Row([
        dbc.Col(card('Cluster Sizes',          dcc.Graph(figure=cluster_size_fig)),  md=6),
        dbc.Col(card('Rates by Cluster',       dcc.Graph(figure=cluster_rates_fig)), md=6),
    ]),
    dbc.Row([
        dbc.Col(card('Cluster Summary Table', dash_table.DataTable(
            data=cluster_profiles[['label', 'size', 'arrest_pct', 'domestic_pct', 'avg_hour', 'night_pct']].to_dict('records'),
            columns=[
                {'name': 'Cluster',       'id': 'label'},
                {'name': 'Size',          'id': 'size'},
                {'name': 'Arrest %',      'id': 'arrest_pct'},
                {'name': 'Domestic %',    'id': 'domestic_pct'},
                {'name': 'Avg Hour',      'id': 'avg_hour'},
                {'name': 'Night %',       'id': 'night_pct'},
            ],
            style_cell={'textAlign': 'center', 'padding': '8px'},
            style_header={'backgroundColor': '#2c3e50', 'color': 'white', 'fontWeight': 'bold'},
        )), md=12),
    ]),
])

if stream_df is not None:
    # Aggregate: total incidents per window across all districts
    window_totals = stream_df.groupby('window_start', as_index=False)['total'].sum()
    stream_timeline = px.area(
        window_totals, x='window_start', y='total',
        title='Total Incidents per 5-min Window (all districts)',
        labels={'window_start': 'Window Start', 'total': 'Incident Count'},
        template='plotly_white', color_discrete_sequence=['#3498db'],
    )

    # Top-10 districts by incident count
    dist_summary = (stream_df.groupby('district', as_index=False)
                    .agg(total=('total', 'sum'), arrests=('arrests', 'sum'),
                         domestic=('domestic', 'sum'))
                    .assign(arrest_rate=lambda d: (d['arrests'] / d['total'].clip(lower=1)).round(4))
                    .sort_values('total', ascending=False).head(10))
    dist_bar = px.bar(
        dist_summary, x='district', y='total', color='arrest_rate',
        title='Total Incidents by District (top 10)',
        labels={'district': 'District', 'total': 'Incidents', 'arrest_rate': 'Arrest Rate'},
        template='plotly_white', color_continuous_scale='RdYlGn_r',
    )

    # Arrest-rate heatmap: district × hour-of-window
    stream_df['hour'] = stream_df['window_start'].dt.hour
    heat = (stream_df.groupby(['district', 'hour'], as_index=False)
            .agg(arrests=('arrests', 'sum'), total=('total', 'sum'))
            .assign(arrest_rate=lambda d: (d['arrests'] / d['total'].clip(lower=1)).round(3)))
    top_districts = dist_summary['district'].tolist()
    heat_top = heat[heat['district'].isin(top_districts)]
    heat_pivot = heat_top.pivot(index='district', columns='hour', values='arrest_rate').fillna(0)
    heat_fig = go.Figure(go.Heatmap(
        z=heat_pivot.values, x=heat_pivot.columns.tolist(),
        y=heat_pivot.index.tolist(),
        colorscale='YlOrRd', colorbar=dict(title='Arrest Rate'),
    ))
    heat_fig.update_layout(title='Arrest Rate by District × Hour (streaming windows)',
                           xaxis_title='Hour of Day', yaxis_title='District',
                           template='plotly_white')

    # Display table: latest 50 window results
    table_df = stream_df.tail(50).copy()
    table_df['window_start'] = table_df['window_start'].astype(str)

    TAB_STREAM = dbc.Tab(label='Streaming ✓', tab_id='stream', children=[
        dbc.Row([dbc.Col(dbc.Alert(
            f'Pipeline active — {len(stream_df):,} window results loaded '
            f'({stream_df["window_start"].min().date()} → {stream_df["window_start"].max().date()})',
            color='success', className='mb-3'
        ), md=12)]),
        dbc.Row([dbc.Col(card('Crime Incidents Over Time (5-min windows)', dcc.Graph(figure=stream_timeline)), md=12)]),
        dbc.Row([
            dbc.Col(card('Incidents by District', dcc.Graph(figure=dist_bar)), md=6),
            dbc.Col(card('Arrest Rate: District × Hour', dcc.Graph(figure=heat_fig)), md=6),
        ]),
        dbc.Row([dbc.Col(card('Latest Window Results', dash_table.DataTable(
            data=table_df.to_dict('records'),
            columns=[{'name': c, 'id': c} for c in table_df.columns],
            style_cell={'textAlign': 'center', 'padding': '6px', 'fontSize': '13px'},
            style_header={'backgroundColor': '#2c3e50', 'color': 'white', 'fontWeight': 'bold'},
            page_size=15, sort_action='native', filter_action='native',
        )), md=12)]),
    ])
else:
    TAB_STREAM = dbc.Tab(label='Streaming', tab_id='stream', children=[
        dbc.Alert(
            'No streaming results yet. Start Docker, run producer.py, then flink_job.py. '
            'Results will appear in outputs/streaming/window_results/.',
            color='info', className='m-4'
        )
    ])

app.layout = html.Div([
    NAVBAR,
    dbc.Container([
        dbc.Tabs([TAB_EDA, TAB_CLF, TAB_CLUSTER, TAB_STREAM],
                 id='tabs', active_tab='eda'),
    ], fluid=True),
], style={'backgroundColor': '#f8f9fa', 'minHeight': '100vh'})


if __name__ == '__main__':
    print('Dashboard running at http://localhost:8050')
    app.run(debug=False, port=8050)
