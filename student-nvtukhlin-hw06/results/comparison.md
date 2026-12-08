Тестовая часть: {'rows': 1501346, 'id_hash_sum': '4831433118316256334782', 'positives': 673902}

| Модель | Параметры | Порог | PR-AUC | ROC-AUC | Log loss | Точность | Полнота | Обучение, с (медиана) | Прогноз, с (медиана) | Полная цена подбора, с |
|---|---|---|---|---|---|---|---|---|---|---|
| Свой SGD | learning_rate=4.0, reg_param=0.0001, mini_batch_fraction=0.1, best_iteration=61, patience=10, max_iter=300 | 0.35 | 0.9301 | 0.9444 | 0.2987 | 0.8020 | 0.9084 | 48.8 | 0.38 | 708.1 |
| Spark LogisticRegression | regParam=0.0001, elasticNetParam=0.0, maxIter=100, tol=1e-06, standardization=True, iterations=11 | 0.35 | 0.9301 | 0.9444 | 0.2987 | 0.8023 | 0.9081 | 4.5 | 0.68 | 0.0 |
| RandomForestClassifier | numTrees=50, maxDepth=10, maxBins=64, featureSubsetStrategy=sqrt, subsamplingRate=0.8, bootstrap=True, seed=42 | 0.45 | 0.9912 | 0.9926 | 0.1250 | 0.9421 | 0.9543 | 218.8 | 4.70 | 240.6 |
