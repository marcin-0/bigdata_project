# k8s

Aucun manifeste Kubernetes n'est utilisé dans ce projet (le sujet indique « if applicable »).

Le pipeline s'exécute dans le service Onyxia `vscode-pyspark` (un pod du namespace
`user-m-szymanski-ece`) : Spark tourne en mode `local[*]` dans ce pod, et les données sont lues
et écrites directement sur le stockage objet S3 d'Onyxia.

Avec un volume 100 fois plus grand, le même code Spark serait soumis au cluster Kubernetes
(`spark-submit --master k8s://...`) et l'ingestion deviendrait un `Job` ou un `CronJob`
Kubernetes ; les manifestes correspondants seraient alors placés dans ce dossier.
