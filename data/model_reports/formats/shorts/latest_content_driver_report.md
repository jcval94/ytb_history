# Content Driver Models Report

Generated at: 2026-12-31T18:04:47.587142+00:00

## Targets evaluados
- future_log_views_delta_7d
- future_relative_views_delta_7d
- future_engagement_delta_7d
- content_value_score_7d

## Modelos entrenados
- random_forest_regressor
- linear_regularized_regressor
- shallow_tree_regressor

## Mejor modelo por target
- content_value_score_7d: shallow_tree_regressor (spearman=0.420183)
- future_engagement_delta_7d: random_forest_regressor (spearman=1.0)
- future_log_views_delta_7d: random_forest_regressor (spearman=0.712869)
- future_relative_views_delta_7d: random_forest_regressor (spearman=0.296426)

## Top variables por target
- **content_value_score_7d**: views_delta, views_delta, engagement_rate, channel_momentum_score, views_delta
- **future_engagement_delta_7d**: ai_semantic_score, alpha_score, channel_momentum_score, channel_relative_success_score, curiosity_semantic_score
- **future_log_views_delta_7d**: views_delta, views_delta, engagement_rate, views_delta, channel_momentum_score
- **future_relative_views_delta_7d**: channel_momentum_score, channel_momentum_score, engagement_rate, engagement_rate, metadata_changed

## Variables con dirección (positive/negative/mixed)
Ver `latest_content_driver_feature_direction.csv` para detalle por feature.

## Importancia por grupo
- future_relative_views_delta_7d / linear_regularized_regressor / channel_context: 95.37884201
- future_relative_views_delta_7d / random_forest_regressor / channel_context: 47.33511519
- future_relative_views_delta_7d / linear_regularized_regressor / engagement_context: 40.62439523
- future_relative_views_delta_7d / random_forest_regressor / engagement_context: 26.1677411
- future_relative_views_delta_7d / linear_regularized_regressor / metadata: 3.91943439
- content_value_score_7d / linear_regularized_regressor / engagement_context: 1.16737378
- future_log_views_delta_7d / random_forest_regressor / engagement_context: 1.08301016
- future_log_views_delta_7d / shallow_tree_regressor / engagement_context: 0.99734584
- content_value_score_7d / shallow_tree_regressor / engagement_context: 0.92934695
- future_relative_views_delta_7d / shallow_tree_regressor / channel_context: 0.7485466

**Estas importancias son predictivas, no causales.**

**En RF, la dirección se estima con directional analysis, no con impurity importance.**