# Content Driver Models Report

Generated at: 2026-12-31T18:06:51.596825+00:00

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
- content_value_score_7d: linear_regularized_regressor (spearman=0.830362)
- future_engagement_delta_7d: random_forest_regressor (spearman=1.0)
- future_log_views_delta_7d: random_forest_regressor (spearman=0.991212)
- future_relative_views_delta_7d: linear_regularized_regressor (spearman=0.68471)

## Top variables por target
- **content_value_score_7d**: metric_confidence_score, opportunity_score, hybrid_decision_score, topic_saturation_score, topic_opportunity_score
- **future_engagement_delta_7d**: ai_semantic_score, alpha_score, channel_momentum_score, channel_relative_success_score, curiosity_semantic_score
- **future_log_views_delta_7d**: alpha_score, views_delta, views_delta, opportunity_score, views_delta
- **future_relative_views_delta_7d**: opportunity_score, alpha_score, metric_confidence_score, hybrid_decision_score, hook_semantic_type__unknown

## Variables con dirección (positive/negative/mixed)
Ver `latest_content_driver_feature_direction.csv` para detalle por feature.

## Importancia por grupo
- future_relative_views_delta_7d / linear_regularized_regressor / engagement_context: 237.38719762
- future_relative_views_delta_7d / linear_regularized_regressor / topic_metrics: 72.50446226
- future_relative_views_delta_7d / linear_regularized_regressor / title_style: 51.53146038
- future_relative_views_delta_7d / linear_regularized_regressor / semantic_cluster: 45.86268402
- future_relative_views_delta_7d / linear_regularized_regressor / model_decision: 23.92053418
- future_relative_views_delta_7d / linear_regularized_regressor / channel_context: 23.81409603
- content_value_score_7d / linear_regularized_regressor / engagement_context: 23.21623154
- future_relative_views_delta_7d / linear_regularized_regressor / semantic_scores: 13.67390247
- content_value_score_7d / linear_regularized_regressor / topic_metrics: 13.24705758
- content_value_score_7d / linear_regularized_regressor / semantic_cluster: 8.27793325

**Estas importancias son predictivas, no causales.**

**En RF, la dirección se estima con directional analysis, no con impurity importance.**