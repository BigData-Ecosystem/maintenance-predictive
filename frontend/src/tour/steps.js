// Étapes de la visite guidée — parcours de A à Z pour un nouvel utilisateur.
// Chaque étape peut cibler un élément réel de l'interface (data-tour) et
// naviguer automatiquement vers sa page avant de mettre l'élément en lumière.
export const TOUR_STORAGE_KEY = "mp-guided-tour-v1";

export const TOUR_STEPS = [
  {
    title: "Bienvenue dans Maintenance Prédictive",
    body:
      "Cette visite guidée vous explique, étape par étape, quoi faire pour importer vos données, lancer le pipeline Big Data et lire les résultats. Utilisez Suivant / Précédent, les flèches du clavier, ou Passer si vous êtes déjà à l'aise.",
  },
  {
    page: "dashboard",
    target: '[data-tour="nav"]',
    title: "Le menu de navigation",
    body:
      "Toute l'application se parcourt depuis ce menu, organisé en 6 sections : Pilotage, Données & Qualité, Batch & Machines, Entrepôt & Benchmarks, ML & Prédictions et Temps réel. Le menu et la page défilent indépendamment, sans jamais recharger l'application.",
  },
  {
    page: "dashboard",
    target: '[data-tour="dashboard-hero"]',
    title: "Votre poste de pilotage",
    body:
      "En arrivant, le tableau de bord résume l'état de la plateforme : volume de données, pannes simulées, qualité du nettoyage, performance du modèle ML et alertes temps réel.",
  },
  {
    page: "dashboard",
    target: '[data-tour="dashboard-kpis"]',
    title: "Les 4 indicateurs clés",
    body:
      "Chaque indicateur provient d'un domaine de l'équipe : Données & Qualité (Insaf), Batch (Alae), Entrepôt (Yassmine), Machine Learning (Naoufal) et Temps réel (Motee).",
  },
  {
    page: "dashboard",
    target: '[data-tour="dashboard-flow"]',
    title: "Le parcours de la donnée",
    body:
      "Les 8 étapes du pipeline sont résumées ici : génération → HDFS → Pig → MapReduce → Hive → ML → streaming Spark → HBase. C'est le fil rouge de toute la plateforme.",
  },
  {
    page: "console",
    target: '[data-tour="nav-console"]',
    advanceOnClick: true,
    title: "Passons à l'action : la Console pipeline",
    body:
      "Tout ce qui s'exécute se pilote depuis la Console pipeline. Cliquez sur l'élément surligné (ou sur Suivant) pour découvrir comment ajouter des données et lancer les traitements.",
  },
  {
    page: "console",
    target: '[data-tour="console-upload"]',
    title: "Importer VOTRE jeu de données",
    body:
      "Glissez-déposez un ou plusieurs fichiers CSV ou cliquez sur « Choisir des CSV ». En-tête attendu : machine_id, event_time, temperature, vibration, pression, panne. Le bouton « Modèle CSV » télécharge un exemple prêt à l'emploi. Les lignes sont validées puis découpées par jour dans data/raw, et le résumé générateur est mis à jour automatiquement.",
  },
  {
    page: "console",
    target: '[data-tour="console-runall"]',
    title: "Lancer le pipeline complet en 1 clic",
    body:
      "« Échantillon » génère 12 machines sur 2 jours puis enchaîne tout le pipeline ; « Jeu complet » génère 200 machines sur 7 jours. Après un import CSV, le bouton « Tester le jeu importé » rejoue audit qualité, HDFS, Pig, MapReduce, entrepôt, ML, scoring et streaming SANS écraser vos données.",
  },
  {
    page: "console",
    target: '[data-tour="console-groups"]',
    title: "Exécuter étape par étape, par rôle",
    body:
      "Chaque membre possède ses propres tâches exécutables à l'unité : Insaf (import, génération, HDFS, audit qualité), Alae (Pig, MapReduce, export batch), Yassmine (entrepôt Hive, benchmark), Naoufal (entraînement ML, scoring, parité) et Motee (streaming, HBase). Chaque bouton « Exécuter » est journalisé en direct.",
  },
  {
    page: "quality",
    target: '[data-tour="quality-kpis"]',
    title: "Contrôler la qualité des données",
    body:
      "Après l'audit, la page Qualité & Audit montre si le jeu est valide : schéma, volume, bornes des capteurs, doublons, valeurs manquantes et étiquettes de panne. Si un contrôle échoue sur votre CSV, corrigez le fichier puis réimportez-le.",
  },
  {
    page: "predictions",
    target: '[data-tour="predictions-kpis"]',
    title: "Lire les prédictions du modèle ML",
    body:
      "Le modèle Random Forest prédit la probabilité de panne dans les 30 prochaines minutes. Cette page affiche l'AUC ROC, le seuil de décision, les fenêtres machines à risque et le scoring batch issu de votre jeu de données.",
  },
  {
    page: "alerts",
    target: '[data-tour="alerts-kpis"]',
    title: "Surveiller le temps réel",
    body:
      "Les alertes issues de Spark Structured Streaming et l'état HBase signalent les machines critiques en continu, avec les seuils de température, vibration et pression.",
  },
  {
    title: "Vous êtes prêt à utiliser la plateforme",
    body:
      "Rappel du parcours : Console pipeline → importer un CSV (ou générer un échantillon) → exécuter « Tester le jeu importé » (ou « Échantillon ») → consulter Qualité & Audit, Prédictions ML et Alertes temps réel. Vous pouvez rejouer cette visite guidée à tout moment avec le bouton « Visite guidée » en haut à droite.",
  },
];
