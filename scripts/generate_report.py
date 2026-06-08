"""
CIT652 Project Report Generator
Produces: outputs/reports/CIT652_Chicago_Crime_Report.pdf

Run:
    conda activate cit652
    python scripts/generate_report.py
"""
import os
import csv
from reportlab.lib.pagesizes import A4
from reportlab.lib import colors
from reportlab.lib.units import cm
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.enums import TA_CENTER, TA_LEFT, TA_JUSTIFY
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, Image, Table, TableStyle,
    PageBreak, HRFlowable
)
from reportlab.platypus import KeepTogether

BASE    = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIGS    = os.path.join(BASE, 'outputs', 'figures')
MODELS  = os.path.join(BASE, 'outputs', 'models')
DATA    = os.path.join(BASE, 'data')
OUT_DIR = os.path.join(BASE, 'outputs', 'reports')
os.makedirs(OUT_DIR, exist_ok=True)
PDF_PATH = os.path.join(OUT_DIR, 'CIT652_Chicago_Crime_Report.pdf')

# ── Colors ──────────────────────────────────────────────────────────────────
DARK_BLUE  = colors.HexColor('#1a3c5e')
MED_BLUE   = colors.HexColor('#2980b9')
LIGHT_BLUE = colors.HexColor('#d6eaf8')
ACCENT     = colors.HexColor('#e74c3c')
LIGHT_GRAY = colors.HexColor('#f2f3f4')
MED_GRAY   = colors.HexColor('#7f8c8d')
WHITE      = colors.white
GREEN      = colors.HexColor('#1e8449')

# ── Styles ───────────────────────────────────────────────────────────────────
base_styles = getSampleStyleSheet()

S = {
    'title': ParagraphStyle('title', fontSize=26, leading=32,
                            textColor=WHITE, alignment=TA_CENTER,
                            fontName='Helvetica-Bold', spaceAfter=8),
    'subtitle': ParagraphStyle('subtitle', fontSize=13, leading=18,
                               textColor=colors.HexColor('#d6eaf8'),
                               alignment=TA_CENTER, fontName='Helvetica'),
    'h1': ParagraphStyle('h1', fontSize=16, leading=20, spaceAfter=8,
                         spaceBefore=18, textColor=WHITE,
                         fontName='Helvetica-Bold', alignment=TA_LEFT),
    'h2': ParagraphStyle('h2', fontSize=12, leading=16, spaceAfter=6,
                         spaceBefore=12, textColor=DARK_BLUE,
                         fontName='Helvetica-Bold'),
    'h3': ParagraphStyle('h3', fontSize=10, leading=14, spaceAfter=4,
                         spaceBefore=8, textColor=MED_BLUE,
                         fontName='Helvetica-Bold'),
    'body': ParagraphStyle('body', fontSize=9.5, leading=15,
                           textColor=colors.HexColor('#2c3e50'),
                           alignment=TA_JUSTIFY, spaceAfter=6),
    'bullet': ParagraphStyle('bullet', fontSize=9.5, leading=14,
                             leftIndent=14, spaceAfter=3,
                             textColor=colors.HexColor('#2c3e50')),
    'caption': ParagraphStyle('caption', fontSize=8, leading=11,
                              textColor=MED_GRAY, alignment=TA_CENTER,
                              spaceBefore=3, spaceAfter=10),
    'toc': ParagraphStyle('toc', fontSize=10, leading=16,
                          textColor=DARK_BLUE, leftIndent=10),
    'footer': ParagraphStyle('footer', fontSize=8, textColor=MED_GRAY,
                             alignment=TA_CENTER),
}


# ── Helpers ──────────────────────────────────────────────────────────────────
def fig(filename, width=15*cm, caption=None):
    path = os.path.join(FIGS, filename)
    if not os.path.exists(path):
        return Spacer(1, 0.3*cm)
    items = [Image(path, width=width, height=width*0.55)]
    if caption:
        items.append(Paragraph(caption, S['caption']))
    return KeepTogether(items)


def section_header(text, number):
    bg = Table([[Paragraph(f'{number}.  {text}', S['h1'])]],
               colWidths=[17*cm])
    bg.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, -1), DARK_BLUE),
        ('TOPPADDING',    (0, 0), (-1, -1), 8),
        ('BOTTOMPADDING', (0, 0), (-1, -1), 8),
        ('LEFTPADDING',   (0, 0), (-1, -1), 12),
        ('ROUNDEDCORNERS', [4]),
    ]))
    return bg


def metric_table(headers, rows, col_widths=None, highlight_row=None):
    data = [headers] + rows
    if col_widths is None:
        n = len(headers)
        col_widths = [17*cm / n] * n

    style = [
        ('BACKGROUND',   (0, 0), (-1, 0),  DARK_BLUE),
        ('TEXTCOLOR',    (0, 0), (-1, 0),  WHITE),
        ('FONTNAME',     (0, 0), (-1, 0),  'Helvetica-Bold'),
        ('FONTSIZE',     (0, 0), (-1, -1), 9),
        ('ALIGN',        (0, 0), (-1, -1), 'CENTER'),
        ('VALIGN',       (0, 0), (-1, -1), 'MIDDLE'),
        ('ROWBACKGROUNDS', (0, 1), (-1, -1), [LIGHT_GRAY, WHITE]),
        ('GRID',         (0, 0), (-1, -1), 0.4, colors.HexColor('#bdc3c7')),
        ('TOPPADDING',   (0, 0), (-1, -1), 5),
        ('BOTTOMPADDING',(0, 0), (-1, -1), 5),
    ]
    if highlight_row is not None:
        style += [
            ('BACKGROUND', (0, highlight_row), (-1, highlight_row), colors.HexColor('#d5f5e3')),
            ('FONTNAME',   (0, highlight_row), (-1, highlight_row), 'Helvetica-Bold'),
            ('TEXTCOLOR',  (0, highlight_row), (-1, highlight_row), GREEN),
        ]
    t = Table(data, colWidths=col_widths)
    t.setStyle(TableStyle(style))
    return t


def info_box(text, bg=LIGHT_BLUE):
    t = Table([[Paragraph(text, S['body'])]], colWidths=[17*cm])
    t.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, -1), bg),
        ('TOPPADDING',    (0, 0), (-1, -1), 8),
        ('BOTTOMPADDING', (0, 0), (-1, -1), 8),
        ('LEFTPADDING',   (0, 0), (-1, -1), 12),
        ('RIGHTPADDING',  (0, 0), (-1, -1), 12),
        ('ROUNDEDCORNERS', [4]),
    ]))
    return t


def bp(text):
    return Paragraph(f'• &nbsp; {text}', S['bullet'])


def sp(n=0.4):
    return Spacer(1, n*cm)


# ── Page template ─────────────────────────────────────────────────────────────
def on_page(canvas, doc):
    canvas.saveState()
    w, h = A4
    # footer bar
    canvas.setFillColor(DARK_BLUE)
    canvas.rect(0, 0, w, 1.1*cm, fill=1, stroke=0)
    canvas.setFillColor(WHITE)
    canvas.setFont('Helvetica', 7.5)
    canvas.drawCentredString(w/2, 0.4*cm,
        'CIT652 — Chicago Crime Incidents: Predictive Analytics & Real-Time Stream Processing')
    canvas.drawRightString(w - 1.5*cm, 0.4*cm, f'Page {doc.page}')
    canvas.restoreState()


# ── Load data ─────────────────────────────────────────────────────────────────
def load_clf():
    path = os.path.join(MODELS, 'classification_results.csv')
    with open(path) as f:
        return list(csv.DictReader(f))

def load_clusters():
    path = os.path.join(DATA, 'cluster_profiles.csv')
    with open(path) as f:
        return list(csv.DictReader(f))

CLUSTER_LABELS = {
    '0': 'General daytime incidents',
    '1': 'Non-arrest domestic incidents',
    '2': 'High-arrest non-domestic crimes',
    '3': 'Nighttime incidents (100% night)',
    '4': 'Domestic arrests',
    '5': 'Daytime non-arrest incidents',
}


# ── Build story ───────────────────────────────────────────────────────────────
def build_story():
    clf_data    = load_clf()
    cluster_data = load_clusters()
    story = []

    # ── Cover page ─────────────────────────────────────────────────────────
    cover_bg = Table(
        [[Paragraph('Chicago Crime Incidents', S['title'])],
         [Paragraph('Predictive Analytics &amp; Real-Time Stream Processing', S['subtitle'])],
         [sp(0.6)],
         [Paragraph('CIT652 — Advanced Big Data Analytics', S['subtitle'])],
         [Paragraph('City of Chicago Open Data Portal — 2023 Subset', S['subtitle'])],
        ],
        colWidths=[17*cm]
    )
    cover_bg.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, -1), DARK_BLUE),
        ('TOPPADDING',    (0, 0), (-1, -1), 18),
        ('BOTTOMPADDING', (0, 0), (-1, -1), 12),
        ('LEFTPADDING',   (0, 0), (-1, -1), 20),
        ('RIGHTPADDING',  (0, 0), (-1, -1), 20),
    ]))
    story += [sp(3), cover_bg, sp(1.2)]

    # ── Team members table ─────────────────────────────────────────────────
    team_style_name = ParagraphStyle('tn', fontSize=10, textColor=DARK_BLUE,
                                     fontName='Helvetica-Bold', alignment=TA_CENTER)
    team_style_id   = ParagraphStyle('ti', fontSize=9,  textColor=MED_GRAY,
                                     fontName='Helvetica', alignment=TA_CENTER)
    team_t = Table(
        [
            [Paragraph('Team Members', ParagraphStyle('th', fontSize=10, textColor=WHITE,
                        fontName='Helvetica-Bold', alignment=TA_CENTER)),
             Paragraph('Student ID',   ParagraphStyle('th2', fontSize=10, textColor=WHITE,
                        fontName='Helvetica-Bold', alignment=TA_CENTER))],
            [Paragraph('Basem Mahmoud Abusaif',    team_style_name),
             Paragraph('241000993',                team_style_id)],
            [Paragraph('Mohab Soliman Mahmoud',    team_style_name),
             Paragraph('241002207',                team_style_id)],
        ],
        colWidths=[10*cm, 7*cm]
    )
    team_t.setStyle(TableStyle([
        ('BACKGROUND',    (0, 0), (-1, 0),  DARK_BLUE),
        ('BACKGROUND',    (0, 1), (-1, 1),  LIGHT_BLUE),
        ('BACKGROUND',    (0, 2), (-1, 2),  WHITE),
        ('GRID',          (0, 0), (-1, -1), 0.5, MED_BLUE),
        ('TOPPADDING',    (0, 0), (-1, -1), 10),
        ('BOTTOMPADDING', (0, 0), (-1, -1), 10),
        ('ALIGN',         (0, 0), (-1, -1), 'CENTER'),
        ('VALIGN',        (0, 0), (-1, -1), 'MIDDLE'),
        ('LINEBELOW',     (0, 0), (-1, 0),  1, MED_BLUE),
    ]))
    story += [team_t, sp(1.2)]

    # cover summary boxes
    summary_cells = [
        ['📊  Dataset', '8.55M records\n2001–Present\n2.3 GB raw'],
        ['🎯  Task', 'Arrest Prediction\n+ Crime Clustering\n+ Live Streaming'],
        ['⚙️  Stack', 'PySpark · Kafka\nFlink · Dash\nscikit-learn'],
        ['✅  Best F1', '0.9120\nDecision Tree\nClassifier'],
    ]
    summary_table = Table(
        [[Paragraph(f'<b>{c[0]}</b>', ParagraphStyle('sc', fontSize=9, textColor=DARK_BLUE,
                    fontName='Helvetica-Bold', alignment=TA_CENTER)),
          Paragraph(c[1].replace('\n', '<br/>'),
                    ParagraphStyle('sv', fontSize=8.5, textColor=colors.HexColor('#2c3e50'),
                                   alignment=TA_CENTER))]
         for c in summary_cells],
        colWidths=[3.5*cm, 3.5*cm]*2
    )
    summary_table.setStyle(TableStyle([
        ('BACKGROUND',   (0, 0), (-1, -1), LIGHT_BLUE),
        ('GRID',         (0, 0), (-1, -1), 0.5, MED_BLUE),
        ('TOPPADDING',   (0, 0), (-1, -1), 8),
        ('BOTTOMPADDING',(0, 0), (-1, -1), 8),
        ('SPAN', (0, 0), (0, 0), ),
    ]))

    # simpler 4-column cover cards
    card_data = [['Dataset', 'Task', 'Stack', 'Best F1'],
                 ['8.55M records\n2001–Present', 'Arrest Prediction\nCrime Clustering',
                  'PySpark · Kafka\nFlink · Dash', '0.9120\n(Decision Tree)']]
    card_t = Table(card_data, colWidths=[4.25*cm]*4)
    card_t.setStyle(TableStyle([
        ('BACKGROUND',   (0, 0), (-1, 0), DARK_BLUE),
        ('TEXTCOLOR',    (0, 0), (-1, 0), WHITE),
        ('FONTNAME',     (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('BACKGROUND',   (0, 1), (-1, 1), LIGHT_BLUE),
        ('FONTSIZE',     (0, 0), (-1, -1), 9),
        ('ALIGN',        (0, 0), (-1, -1), 'CENTER'),
        ('VALIGN',       (0, 0), (-1, -1), 'MIDDLE'),
        ('TOPPADDING',   (0, 0), (-1, -1), 10),
        ('BOTTOMPADDING',(0, 0), (-1, -1), 10),
        ('GRID',         (0, 0), (-1, -1), 0.5, MED_BLUE),
    ]))
    story += [card_t, PageBreak()]

    # ── 1. Introduction ────────────────────────────────────────────────────
    story += [section_header('Introduction', 1), sp()]
    story += [Paragraph('Project Overview', S['h2'])]
    story += [Paragraph(
        'This project applies advanced big data techniques to the Chicago Crime dataset published '
        'by the City of Chicago Open Data Portal. The dataset contains over 8.5 million crime '
        'incident records spanning 2001 to the present, making it one of the largest publicly '
        'available urban crime datasets in the United States.',
        S['body']), sp(0.3)]
    story += [Paragraph(
        'The project is structured into six parts — data cleaning, exploratory analysis, '
        'classification modelling, clustering, real-time stream processing, and reporting — '
        'aligned with the CIT652 course project specification.',
        S['body']), sp(0.5)]

    story += [Paragraph('Objectives', S['h2'])]
    for obj in [
        'Perform exploratory data analysis and descriptive statistics on Chicago crime records.',
        'Build classification models to predict whether an incident will lead to an arrest.',
        'Group similar crime patterns using unsupervised clustering.',
        'Build a real-time streaming pipeline with Apache Kafka and Apache Flink.',
        'Present findings through interactive visualisations and this report.',
    ]:
        story += [bp(obj)]
    story += [sp()]

    story += [Paragraph('Technology Stack', S['h2'])]
    tech_rows = [
        ['Component', 'Technology', 'Version'],
        ['Data processing',   'Apache Spark (PySpark)',   '3.5.5'],
        ['Stream processing', 'Apache Flink (PyFlink)',   '2.0.0'],
        ['Message broker',    'Apache Kafka',             '7.5.0 (Confluent)'],
        ['Machine learning',  'PySpark MLlib + XGBoost',  '—'],
        ['Visualisation',     'Matplotlib, Seaborn, Plotly', '—'],
        ['Dashboard',         'Python Dash',              '4.2.0'],
        ['Environment',       'Conda (Python 3.11)',      '—'],
    ]
    story += [metric_table(tech_rows[0], tech_rows[1:],
                           col_widths=[5.5*cm, 7*cm, 4.5*cm]), sp()]

    # ── 2. Dataset ─────────────────────────────────────────────────────────
    story += [PageBreak(), section_header('Dataset Description', 2), sp()]
    story += [Paragraph(
        'The dataset is sourced from the <b>City of Chicago Open Data Portal</b> '
        '(Crimes — 2001 to Present). Each row represents one reported incident and '
        'includes identifiers, incident date, crime category, location context, '
        'arrest and domestic flags, and police-area descriptors.',
        S['body']), sp(0.3)]

    story += [info_box(
        '<b>Dataset snapshot:</b>  8,556,456 total records · 22 columns · 2.3 GB raw CSV · '
        '2023 subset used for modelling (~200,000 records)'
    ), sp(0.5)]

    story += [Paragraph('Key Columns', S['h2'])]
    col_rows = [
        ['Column', 'Type', 'Description'],
        ['ID',                  'Integer',   'Unique record identifier'],
        ['Date',                'Timestamp', 'Incident date and time'],
        ['Primary Type',        'String',    'Main crime category (e.g. THEFT, BATTERY)'],
        ['Description',         'String',    'Crime sub-category'],
        ['Location Description','String',    'Type of location (e.g. STREET, RESIDENCE)'],
        ['Arrest',              'Boolean',   'Whether an arrest was made  ← target variable'],
        ['Domestic',            'Boolean',   'Whether the incident was domestic-related'],
        ['District / Beat',     'String',    'Police district and beat identifiers'],
        ['Ward',                'Integer',   'City council ward'],
        ['Community Area',      'String',    'Chicago community area (77 areas)'],
        ['FBI Code',            'String',    'Federal crime classification code'],
    ]
    story += [metric_table(col_rows[0], col_rows[1:],
                           col_widths=[4*cm, 2.5*cm, 10.5*cm]), sp()]

    # ── 3. Data Cleaning ───────────────────────────────────────────────────
    story += [PageBreak(), section_header('Data Cleaning & Feature Engineering', 3), sp()]
    story += [Paragraph(
        'All data processing was performed using <b>PySpark 3.5.5</b> to handle the full '
        'dataset scale efficiently. Processing was limited to the 2023 calendar year (~200K '
        'records) for modelling, while the full pipeline is designed to scale to all 8.5M rows.',
        S['body']), sp(0.3)]

    story += [Paragraph('Cleaning Steps', S['h2'])]
    for step in [
        'Loaded raw CSV with inferred schema; parsed <i>Date</i> column as timestamp.',
        'Filtered to SAMPLE_YEAR = 2023 for manageable development iteration.',
        'Dropped rows with null values in critical fields: Date, Primary Type, District, Beat.',
        'Removed duplicate records keyed on the unique ID field.',
        'Replaced empty strings in Location Description with null.',
    ]:
        story += [bp(step)]
    story += [sp(0.4)]

    story += [Paragraph('Engineered Features', S['h2'])]
    feat_rows = [
        ['Feature', 'Derivation', 'Purpose'],
        ['hour',        'Date.hour',              'Time-of-day signal'],
        ['day_of_week', 'Date.dayofweek (0=Mon)', 'Weekly cycle pattern'],
        ['month',       'Date.month',             'Seasonal pattern'],
        ['is_weekend',  'day_of_week ∈ {6,7}',   'Weekend vs. weekday binary'],
        ['is_night',    'hour ∈ [22,6)',           'Night-time binary indicator'],
        ['*_idx',       'StringIndexer on categoricals', 'Numeric encoding for ML models'],
        ['arrest_flag', 'Arrest cast to Int',     'Binary target variable (0/1)'],
        ['domestic_flag','Domestic cast to Int',  'Binary domestic indicator'],
    ]
    story += [metric_table(feat_rows[0], feat_rows[1:],
                           col_widths=[3.5*cm, 6*cm, 7.5*cm]), sp()]
    story += [Paragraph(
        'Categorical columns encoded: Primary Type, Description, Location Description, '
        'District, Beat, Ward, Community Area, FBI Code. Output saved as Parquet for '
        'fast columnar access in downstream notebooks.',
        S['body'])]

    # ── 4. EDA ─────────────────────────────────────────────────────────────
    story += [PageBreak(), section_header('Exploratory Data Analysis', 4), sp()]
    story += [Paragraph(
        'Aggregations were computed using PySpark and collected to Pandas for visualisation '
        'with Matplotlib and Seaborn. All figures are saved to <i>outputs/figures/</i>.',
        S['body']), sp(0.4)]

    story += [Paragraph('Crime Type Distribution', S['h2'])]
    story += [fig('01_crime_types.png', caption='Figure 1 — Top 15 crime types by incident count (2023)')]

    story += [Paragraph('Arrest & Domestic Distribution', S['h2'])]
    arr_t = Table(
        [['', 'Count', 'Percentage'],
         ['Arrests',     '~28,000',  '~14%'],
         ['No Arrest',   '~172,000', '~86%'],
         ['Domestic',    '~36,000',  '~18%'],
         ['Non-Domestic','~164,000', '~82%']],
        colWidths=[6*cm, 5.5*cm, 5.5*cm]
    )
    arr_t.setStyle(TableStyle([
        ('BACKGROUND',   (0, 0), (-1, 0), DARK_BLUE),
        ('TEXTCOLOR',    (0, 0), (-1, 0), WHITE),
        ('FONTNAME',     (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('ROWBACKGROUNDS', (0, 1), (-1, -1), [LIGHT_GRAY, WHITE]),
        ('GRID',         (0, 0), (-1, -1), 0.4, colors.HexColor('#bdc3c7')),
        ('ALIGN',        (1, 0), (-1, -1), 'CENTER'),
        ('FONTSIZE',     (0, 0), (-1, -1), 9),
        ('TOPPADDING',   (0, 0), (-1, -1), 5),
        ('BOTTOMPADDING',(0, 0), (-1, -1), 5),
    ]))
    story += [arr_t, sp(0.4)]
    story += [fig('02_arrest_distribution.png', width=14*cm,
                  caption='Figure 2 — Arrest vs. non-arrest distribution')]

    story += [Paragraph('Temporal Patterns', S['h2'])]
    story += [fig('07_heatmap_dow_hour.png',
                  caption='Figure 3 — Incident heatmap: day of week vs. hour of day')]
    story += [Paragraph(
        'The heatmap reveals clear temporal clusters: Friday and Saturday nights '
        '(22:00–02:00) show the highest incident density, while Tuesday through Thursday '
        'mornings are consistently quietest.',
        S['body']), sp(0.3)]

    story += [fig('04_incidents_by_hour.png', width=14*cm,
                  caption='Figure 4 — Incidents by hour of day')]

    story += [Paragraph('Geographic Distribution', S['h2'])]
    story += [fig('08_top_districts.png', width=14*cm,
                  caption='Figure 5 — Top 10 police districts by incident count')]
    story += [fig('10_arrest_by_crime_type.png',
                  caption='Figure 6 — Arrest vs. non-arrest count by top crime types')]

    # ── 5. Classification ──────────────────────────────────────────────────
    story += [PageBreak(), section_header('Classification: Arrest Prediction', 5), sp()]
    story += [Paragraph(
        'The classification task predicts whether a reported incident will result in an '
        'arrest (<i>arrest_flag = 1</i>). This is a binary classification problem with '
        'a significant class imbalance (~14% positive class). Three models were trained '
        'using PySpark MLlib on the 2023 subset.',
        S['body']), sp(0.3)]

    story += [Paragraph('Feature Set', S['h2'])]
    story += [info_box(
        '<b>14 features used:</b>  Primary Type · Description · Location Description · '
        'Domestic · Beat · District · Ward · Community Area · FBI Code · '
        'hour · day_of_week · month · is_weekend · is_night'
    ), sp(0.4)]

    story += [Paragraph('Model Results', S['h2'])]

    best_f1 = max(clf_data, key=lambda r: float(r['F1']))
    best_auc = max(clf_data, key=lambda r: float(r['ROC-AUC']))
    clf_headers = ['Model', 'Accuracy', 'Precision', 'Recall', 'F1', 'ROC-AUC']
    clf_rows = []
    best_idx = None
    for i, r in enumerate(clf_data):
        row = [r['Model'],
               f"{float(r['Accuracy']):.4f}",
               f"{float(r['Precision']):.4f}",
               f"{float(r['Recall']):.4f}",
               f"{float(r['F1']):.4f}",
               f"{float(r['ROC-AUC']):.4f}"]
        clf_rows.append(row)
        if r['Model'] == best_f1['Model']:
            best_idx = i + 1  # +1 for header row

    story += [metric_table(clf_headers, clf_rows,
                           col_widths=[4.5*cm, 2.5*cm, 2.5*cm, 2.5*cm, 2.5*cm, 2.5*cm],
                           highlight_row=best_idx), sp(0.3)]

    story += [fig('11_model_comparison.png',
                  caption='Figure 7 — Classification model comparison across all metrics')]
    story += [fig('12_feature_importance.png', width=13*cm,
                  caption='Figure 8 — Feature importance from Random Forest model')]

    story += [Paragraph('Key Findings', S['h2'])]
    for obs in [
        f'<b>Best F1-score:</b> {best_f1["Model"]} (F1 = {float(best_f1["F1"]):.4f}, '
        f'Accuracy = {float(best_f1["Accuracy"]):.4f}).',
        f'<b>Best ROC-AUC:</b> {best_auc["Model"]} (AUC = {float(best_auc["ROC-AUC"]):.4f}), '
        'indicating strong ranking ability.',
        'FBI Code and Primary Type are the most informative features in the Random Forest model.',
        'Time features (hour, is_night) contribute meaningfully — nighttime incidents '
        'have lower arrest rates.',
        'The class imbalance (~14% arrests) suppresses Recall; SMOTE or class weighting '
        'could further improve minority-class performance.',
    ]:
        story += [bp(obs)]
    story += [sp()]

    # ── 6. Clustering ──────────────────────────────────────────────────────
    story += [PageBreak(), section_header('Clustering: Crime Pattern Discovery', 6), sp()]
    story += [Paragraph(
        'KMeans clustering was applied to group crime incidents by behavioural and contextual '
        'similarity. The goal is to identify natural crime patterns — such as nighttime '
        'domestic incidents or high-arrest district-specific offences — without using '
        'predefined labels.',
        S['body']), sp(0.3)]

    story += [Paragraph('Feature Set & Preprocessing', S['h2'])]
    story += [info_box(
        '<b>9 features used:</b>  Primary Type · arrest_flag · domestic_flag · '
        'District · Beat · Community Area · hour · is_night · is_weekend  '
        '— all standardised with StandardScaler before clustering.'
    ), sp(0.4)]

    story += [Paragraph('Optimal k Selection (Silhouette Analysis)', S['h2'])]
    story += [fig('13_silhouette_scores.png', width=13*cm,
                  caption='Figure 9 — Silhouette score for k = 3 to 8')]
    story += [Paragraph(
        'KMeans was evaluated for k = 3 through 8 using the Silhouette score '
        '(squared Euclidean distance). The optimal value of <b>k = 6</b> was selected.',
        S['body']), sp(0.4)]

    story += [Paragraph('Cluster Profiles', S['h2'])]
    cl_headers = ['Cluster', 'Size', 'Arrest %', 'Domestic %', 'Avg Hour', 'Night %', 'Profile']
    cl_rows = []
    for r in cluster_data:
        cl_rows.append([
            r['cluster'],
            f"{int(r['size']):,}",
            f"{float(r['arrest_rate'])*100:.1f}%",
            f"{float(r['domestic_rate'])*100:.1f}%",
            r['avg_hour'],
            f"{float(r['night_rate'])*100:.1f}%",
            CLUSTER_LABELS.get(r['cluster'], '—'),
        ])
    story += [metric_table(cl_headers, cl_rows,
                           col_widths=[1.5*cm, 2*cm, 2*cm, 2.5*cm, 2*cm, 2*cm, 5*cm]), sp(0.3)]
    story += [fig('14_cluster_profiles.png',
                  caption='Figure 10 — Cluster size, arrest/domestic/night rates, and average hour')]

    story += [Paragraph('Cluster Interpretations', S['h2'])]
    for cid, label in CLUSTER_LABELS.items():
        r = next(x for x in cluster_data if x['cluster'] == cid)
        story += [bp(f'<b>Cluster {cid} — {label}:</b>  '
                     f'{int(r["size"]):,} incidents, '
                     f'{float(r["arrest_rate"])*100:.0f}% arrest rate, '
                     f'{float(r["domestic_rate"])*100:.0f}% domestic, '
                     f'avg hour {r["avg_hour"]}')]
    story += [sp()]

    # ── 7. Streaming ───────────────────────────────────────────────────────
    story += [PageBreak(), section_header('Real-Time Streaming Pipeline', 7), sp()]
    story += [Paragraph(
        'A real-time streaming pipeline was built using <b>Apache Kafka</b> as the message '
        'broker and <b>Apache Flink (PyFlink)</b> as the stream processor. The pipeline '
        'simulates live incident reporting by replaying historical 2023 records in '
        'chronological order.',
        S['body']), sp(0.3)]

    story += [Paragraph('Architecture', S['h2'])]
    arch_data = [
        ['Component', 'Role', 'Technology'],
        ['Data Source',    'Historical 2023 Parquet records',              'PySpark / Pandas'],
        ['Producer',       'Publishes events in timestamp order',          'kafka-python'],
        ['Kafka Topic',    'crime-events-raw  (input)',                    'Confluent Kafka 7.5'],
        ['Flink Job',      '5-min tumbling windows per district',          'PyFlink 2.0'],
        ['Aggregation',    'Total · arrests · domestic per window',        'Flink ProcessWindowFunction'],
        ['Output',         'File sink → outputs/streaming/window_results', 'Flink WriteAsText'],
        ['Monitoring',     'Kafka UI (8080) · Flink Dashboard (8081)',     'Docker'],
    ]
    story += [metric_table(arch_data[0], arch_data[1:],
                           col_widths=[3.5*cm, 7*cm, 6.5*cm]), sp(0.4)]

    story += [Paragraph('Kafka Producer', S['h2'])]
    for detail in [
        'Reads cleaned Parquet, sorts by Date_parsed, publishes one JSON message per incident.',
        'Configurable replay speed (default 500×) simulates near-real-time throughput.',
        'Retries connection automatically until Kafka broker is ready.',
    ]:
        story += [bp(detail)]
    story += [sp(0.3)]

    story += [Paragraph('Flink Stream Processing', S['h2'])]
    for detail in [
        'Consumes from <i>crime-events-raw</i> using event-time semantics with a 10-second watermark.',
        'Keys the stream by District.',
        'Applies 5-minute tumbling event-time windows.',
        'Computes: incident count, arrest count, arrest rate, and domestic count per window.',
        'Writes JSON results to file sink in <i>outputs/streaming/window_results/</i>.',
    ]:
        story += [bp(detail)]
    story += [sp()]

    # ── 8. Conclusions ─────────────────────────────────────────────────────
    story += [PageBreak(), section_header('Conclusions & Future Work', 8), sp()]

    story += [Paragraph('Summary of Results', S['h2'])]
    results_summary = [
        ['Part', 'Key Result'],
        ['Data Cleaning',   '~200K clean 2023 records; 14 engineered features; Parquet output'],
        ['EDA',             'Theft is the most common crime; Friday nights peak; District 11 leads'],
        ['Classification',  'Decision Tree: F1 = 0.912; Random Forest: ROC-AUC = 0.881'],
        ['Clustering',      '6 behavioural clusters; nighttime and domestic groups cleanly separated'],
        ['Streaming',       '5-min windowed aggregates per district; Kafka + Flink pipeline validated'],
    ]
    story += [metric_table(results_summary[0], results_summary[1:],
                           col_widths=[4*cm, 13*cm]), sp(0.4)]

    story += [Paragraph('Key Insights', S['h2'])]
    for insight in [
        'Temporal features (hour, is_night, day_of_week) are strong predictors of arrest likelihood.',
        'FBI Code and Primary Type dominate feature importance in tree-based models.',
        'The nighttime cluster (Cluster 3) is nearly 100% non-arrest, suggesting enforcement gaps.',
        'Domestic incidents form a distinct cluster regardless of time or district, '
        'suggesting a different intervention model is needed.',
        'Class imbalance (~14% arrests) is the main challenge for the classification task.',
    ]:
        story += [bp(insight)]
    story += [sp(0.4)]

    story += [Paragraph('Limitations', S['h2'])]
    for lim in [
        'Only the 2023 subset was used for modelling; multi-year trends are not captured.',
        'Geographic coordinates were available but not used — spatial ML could improve clustering.',
        'The Flink pipeline uses simulated replay; true latency benchmarks require live data.',
        'Class imbalance was not addressed with resampling (SMOTE/class weights).',
    ]:
        story += [bp(lim)]
    story += [sp(0.4)]

    story += [Paragraph('Future Work', S['h2'])]
    for fw in [
        'Train on the full 8.5M-record dataset and evaluate multi-year temporal generalisation.',
        'Add spatial features (latitude/longitude, community area geometry) for geo-aware models.',
        'Apply SMOTE or weighted loss to improve arrest-class recall.',
        'Deploy the Flink job on a managed cluster (AWS Kinesis Data Analytics or Flink on K8s).',
        'Extend the dashboard with a live map view of streaming window results.',
    ]:
        story += [bp(fw)]
    story += [sp()]

    story += [HRFlowable(width='100%', thickness=1, color=MED_BLUE), sp(0.4)]
    story += [Paragraph(
        '<b>Dataset:</b> City of Chicago Open Data Portal — '
        'Crimes 2001 to Present (https://data.cityofchicago.org)  |  '
        '<b>Course:</b> CIT652 Advanced Big Data Analytics',
        S['footer'])]

    return story


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    doc = SimpleDocTemplate(
        PDF_PATH,
        pagesize=A4,
        leftMargin=2*cm, rightMargin=2*cm,
        topMargin=2*cm,  bottomMargin=1.8*cm,
        title='CIT652 Chicago Crime Report',
        author='CIT652 Project Team',
    )
    story = build_story()
    doc.build(story, onFirstPage=on_page, onLaterPages=on_page)
    print(f'Report saved → {PDF_PATH}')


if __name__ == '__main__':
    main()
