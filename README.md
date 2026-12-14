# Datalake Pipeline — Crédit-Garantie

Framework standardisé pour pipelines médaillon (Bronze / Silver / Gold)
sur l'axe Crédit-Garantie d'une banque.

Ce dépôt contient le code du framework, les configurations par table et des
jeux de test fictifs. Les données, les dictionnaires métier, les rapports et
les tableaux de bord alimentés par des données réelles restent chez l'entreprise
et ne sont pas publiés.

## Structure

- `datalake_lib/` — bibliothèque Python réutilisable (read / quality / write / log / config)
- `dags/` — DAGs Airflow et configs YAML par table
- `scripts/` — outils (génération de configs, fixtures, etc.)
- `tests/` — tests unitaires pytest
- `powerbi/` — modèle sémantique et rapport Power BI (sans données)

## Développement

Le code est écrit en local, l'exécution se fait sur la VM via dossier partagé
VirtualBox.

## Déploiement sur la VM

\`\`\`bash
# Sur la VM, une seule fois
cd /media/sf_datalake-pipeline
pip install -e .
\`\`\`

Les changements locaux sont immédiatement visibles via le dossier partagé.
