# Content Driver Models Report

Generated at: 2026-12-28T21:02:20.112454+00:00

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
- content_value_score_7d: random_forest_regressor (spearman=0.525758)
- future_engagement_delta_7d: random_forest_regressor (spearman=1.0)
- future_log_views_delta_7d: random_forest_regressor (spearman=0.786327)
- future_relative_views_delta_7d: random_forest_regressor (spearman=0.44954)

## Top variables por target
- **content_value_score_7d**: views_delta, views_delta, engagement_rate, metadata_changed, views_delta
- **future_engagement_delta_7d**: channel_momentum_score, engagement_rate, has_ai_word, has_finance_word, has_number
- **future_log_views_delta_7d**: views_delta, views_delta, views_delta, engagement_rate, metadata_changed
- **future_relative_views_delta_7d**: channel_momentum_score, engagement_rate, views_delta, metadata_changed, channel_momentum_score

## Variables con dirección (positive/negative/mixed)
Ver `latest_content_driver_feature_direction.csv` para detalle por feature.

## Importancia por grupo
- future_relative_views_delta_7d / linear_regularized_regressor / engagement_context: 24.83808746
- future_relative_views_delta_7d / linear_regularized_regressor / channel_context: 15.2080859
- content_value_score_7d / linear_regularized_regressor / engagement_context: 1.95261611
- future_log_views_delta_7d / random_forest_regressor / engagement_context: 1.26017074
- future_log_views_delta_7d / shallow_tree_regressor / engagement_context: 1.0
- content_value_score_7d / shallow_tree_regressor / engagement_context: 0.99580465
- future_log_views_delta_7d / linear_regularized_regressor / engagement_context: 0.97072277
- future_relative_views_delta_7d / random_forest_regressor / engagement_context: 0.70624189
- content_value_score_7d / linear_regularized_regressor / metadata: 0.660934
- content_value_score_7d / random_forest_regressor / engagement_context: 0.60071946

**Estas importancias son predictivas, no causales.**

**En RF, la dirección se estima con directional analysis, no con impurity importance.**