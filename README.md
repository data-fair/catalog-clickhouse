# <img alt="Data FAIR logo" src="https://cdn.jsdelivr.net/gh/data-fair/data-fair@master/ui/public/assets/logo.svg" width="40"> @data-fair/catalog-clickhouse

ClickHouse plugin for the Data Fair catalogs service.

Le catalogue parcourt les bases de données puis les tables et vues, et importe chaque table en CSV.
Il permet aussi de publier un jeu de données Data Fair dans une table ClickHouse, en création ou en remplacement.

## Configuration

| Champ | Requis | Description |
|-------|--------|-------------|
| `url` | oui | Adresse HTTP(S) de ClickHouse. `http://hôte:8123` en HTTP, `https://hôte:8443` sur ClickHouse Cloud. Les identifiants ne doivent pas être dans l'URL. |
| `username` | non | Utilisateur ClickHouse. `default` si vide. |
| `password` | non | Mot de passe de l'utilisateur. Vide si l'utilisateur n'en a pas. |
| `database` | non | Restreint le catalogue à cette base. Sinon toutes les bases accessibles sont listées. |
| `dataFairApiKey` | non | Clé d'API Data Fair, utilisée uniquement pour publier des jeux de données privés. Vide pour ne publier que des jeux de données publics. |

Le mot de passe et la clé d'API sont stockés comme secrets et masqués (`********`) dans la configuration.

## Import

- Navigation : base de données → tables et vues → import CSV.
- La recherche filtre le niveau courant par nom.
- Les tables temporaires et les tables internes des vues matérialisées (`.inner*`) sont masquées.
- Les colonnes ClickHouse sont mappées vers le schéma data-fair : entiers, flottants et décimaux, booléens, dates, horodatages, chaînes. Les types complexes (Array, Map, Tuple, JSON, Variant, Dynamic…) sont importés sous forme de chaînes JSON. Les colonnes Nested sont éclatées par ClickHouse en `n.a`, `n.b`… et importées comme des tableaux JSON.
- L'export utilise le format `JSONEachRow` plutôt que le CSV natif de ClickHouse : une colonne = une valeur, les NULL sont préservés, les dates sont en ISO 8601, et une erreur serveur en cours de flux fait échouer l'import au lieu de laisser un CSV tronqué.

## Publication

Deux actions sont disponibles :

- **Créer une ressource** : crée une table dans la base sélectionnée. Le nom de la table est dérivé du slug du jeu de données ; un suffixe `_2`, `_3`… est ajouté si le nom est déjà pris.
- **Écraser une ressource** : remplace la table sélectionnée.

Les données sont lues depuis l'API Data Fair du jeu de données (`/lines`, par pages de 10 000 lignes) puis insérées dans une table temporaire `MergeTree`. La table n'est renommée à sa destination finale qu'une fois toutes les pages insérées : une publication qui échoue ne tronque jamais la table précédente. En remplacement, l'ancienne table est renommée puis supprimée, ce qui évite une fenêtre sans table.

Les clés de champs sont normalisées pour devenir des noms de colonnes ClickHouse valides : accents supprimés, caractères non alphanumériques remplacés par `_`, doublons suffixés. Les champs calculés Data Fair (par exemple `_geoshape`) ne sont pas publiés.

Pour publier un jeu de données privé, renseignez `dataFairApiKey` avec une clé ayant le droit de lecture sur le jeu de données. Sans clé, le jeu de données doit être lisible publiquement.

## Prérequis

- Un utilisateur ClickHouse avec le droit de lire `system.databases`, `system.tables` et `system.columns`, et `SELECT` sur les tables à importer.
- Pour la publication : les droits `CREATE TABLE`, `INSERT`, `RENAME TABLE` et `DROP TABLE` sur la base cible.
- ClickHouse 24.8 ou plus récent (version supportée par `@clickhouse/client` 1.x).
- Sur ClickHouse Cloud, autoriser l'accès HTTP(S) depuis le service catalogs.

## Limites connues

- Pas de niveau schéma dans ClickHouse : l'arborescence est base → table.
- Pas de pagination côté plugin : la liste du niveau courant est renvoyée en entier, comme pour les autres connecteurs SQL.
- La publication ne crée ni ne remplace de base de données (pas d'action « dossier »).
- Le remplacement d'une table supprime la table précédente ; les vues et tables qui en dépendent doivent être recréées.
- `metadata_modification_time` sert de date de mise à jour : il s'agit de la dernière modification du schéma, pas des données.
- Les noms de champs sont normalisés pour ClickHouse ; les noms d'origine ne sont pas conservés dans la table publiée.
- Une table dont le nom contient `/` ne peut pas être adressée par l'identifiant `base/table` du catalogue.
