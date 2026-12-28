# Content Driver Models Report

Generated at: 2026-12-28T21:01:49.906209+00:00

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
- content_value_score_7d: random_forest_regressor (spearman=0.466367)
- future_engagement_delta_7d: random_forest_regressor (spearman=1.0)
- future_log_views_delta_7d: random_forest_regressor (spearman=0.745999)
- future_relative_views_delta_7d: random_forest_regressor (spearman=0.44473)

## Top variables por target
- **content_value_score_7d**: channel_momentum_score, views_delta, views_delta, engagement_rate, views_delta
- **future_engagement_delta_7d**: channel_momentum_score, engagement_rate, has_ai_word, has_finance_word, has_number
- **future_log_views_delta_7d**: views_delta, views_delta, channel_momentum_score, engagement_rate, views_delta
- **future_relative_views_delta_7d**: engagement_rate, channel_momentum_score, metadata_changed, engagement_rate, views_delta

## Variables con dirección (positive/negative/mixed)
Ver `latest_content_driver_feature_direction.csv` para detalle por feature.

## Importancia por grupo
- content_value_score_7d / linear_regularized_regressor / channel_context: 1.80542861
- future_log_views_delta_7d / random_forest_regressor / engagement_context: 1.25522994
- content_value_score_7d / linear_regularized_regressor / engagement_context: 1.16126041
- future_relative_views_delta_7d / shallow_tree_regressor / engagement_context: 1.0
- future_log_views_delta_7d / shallow_tree_regressor / engagement_context: 0.98957574
- content_value_score_7d / shallow_tree_regressor / engagement_context: 0.98354601
- future_relative_views_delta_7d / linear_regularized_regressor / channel_context: 0.94344639
- future_log_views_delta_7d / linear_regularized_regressor / engagement_context: 0.63605923
- future_log_views_delta_7d / linear_regularized_regressor / channel_context: 0.5662138
- content_value_score_7d / random_forest_regressor / engagement_context: 0.4454081

**Estas importancias son predictivas, no causales.**

**En RF, la dirección se estima con directional analysis, no con impurity importance.**