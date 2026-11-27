import type { Metadata } from '@data-fair/types-catalogs'

/** Publication labels: a ClickHouse resource is a table, a folder is a database. */
const i18n: Metadata['i18n'] = {
  en: {
    actionLabels: {
      createResource: 'Create a table',
      replaceResource: 'Replace a table'
    },
    actionButtons: {
      createResource: 'Create the table in this database',
      replaceResource: 'Replace this table'
    },
    stepTitles: {
      createResource: 'Destination database selection',
      replaceResource: 'Table to replace selection'
    }
  },
  fr: {
    actionLabels: {
      createResource: 'Créer une table',
      replaceResource: 'Remplacer une table'
    },
    actionButtons: {
      createResource: 'Créer la table dans cette base',
      replaceResource: 'Remplacer cette table'
    },
    stepTitles: {
      createResource: 'Sélection de la base de destination',
      replaceResource: 'Sélection de la table à remplacer'
    }
  }
}

export default i18n
