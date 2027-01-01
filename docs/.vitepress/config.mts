import { defineConfig } from 'vitepress'

// https://vitepress.dev/reference/site-config
export default defineConfig({
  title: "SQLRec",
  description: "SQLRec docs",
  base: '/sqlrec/',
  srcExclude: ['reviews/**'],
  ignoreDeadLinks: 'localhostLinks',
  locales: {
    root: {
      label: '简体中文',
      lang: 'zh-CN',
      themeConfig: {
        nav: [
          { text: '主页', link: '/' },
          { text: '文档', link: '/docs/getting-started/introduction' }
        ],
        outline: [2, 6],
        sidebar: [
          {
            text: '快速开始',
            collapsed: true,
            items: [
              { text: 'SQLRec 介绍', link: '/docs/getting-started/introduction' },
              { text: 'Docker 快速开始', link: '/docs/getting-started/docker' }
            ]
          },
          {
            text: '使用指南',
            collapsed: true,
            items: [
              { text: '编写推荐流程', link: '/docs/guides/recommendation-flow' },
              { text: '发布和调用 API', link: '/docs/guides/api' },
              { text: 'A/B 测试', link: '/docs/guides/ab-testing' },
              { text: '客户端连接', link: '/docs/guides/clients' },
              { text: '接入数据源', link: '/docs/guides/data-sources' },
              { text: '模型训练与在线推理', link: '/docs/guides/model-lifecycle' },
              { text: '超时、降级与异常恢复', link: '/docs/guides/exception-recovery' }
            ]
          },
          {
            text: '参考手册',
            collapsed: true,
            items: [
              { text: 'SQL 语法', link: '/docs/reference/sql' },
              { text: '架构设计', link: '/docs/reference/architecture' },
              {
                text: 'UDF',
                collapsed: true,
                items: [
                  { text: 'UDF 概览', link: '/docs/reference/udf/' },
                  { text: '标量函数', link: '/docs/reference/udf/scalar-functions' },
                  { text: '表函数', link: '/docs/reference/udf/table-functions' }
                ]
              },
              {
                text: 'Connector',
                collapsed: true,
                items: [
                  { text: '内置 Connector', link: '/docs/reference/connectors/builtin-connectors' }
                ]
              },
              {
                text: '模型',
                collapsed: true,
                items: [
                  { text: '模型总览', link: '/docs/reference/models/builtin-models' },
                  { text: 'TZRec', link: '/docs/reference/models/tzrec' },
                  { text: 'GBDT', link: '/docs/reference/models/gbdt' },
                  { text: 'Hugging Face', link: '/docs/reference/models/huggingface' }
                ]
              }
            ]
          },
          {
            text: '部署与运维',
            collapsed: true,
            items: [
              { text: '服务部署', link: '/docs/operations/deployment' },
              { text: '可观测性', link: '/docs/operations/observability' }
            ]
          },
          {
            text: '性能测试',
            collapsed: true,
            items: [
              { text: 'SQL性能测试', link: '/docs/performance/sql-benchmark' },
              { text: '模型效果测试', link: '/docs/performance/model-benchmark' }
            ]
          },
          {
            text: '扩展开发',
            collapsed: true,
            items: [
              { text: '开发与测试', link: '/docs/development/testing' },
              { text: '自定义 UDF', link: '/docs/development/custom-udf' },
              { text: '自定义 Connector', link: '/docs/development/custom-connector' },
              { text: '自定义模型', link: '/docs/development/custom-model' }
            ]
          }
        ],
        socialLinks: [
          { icon: 'github', link: 'https://github.com/sqlrec/sqlrec' }
        ]
      }
    },
    en: {
      label: 'English',
      lang: 'en-US',
      link: '/en/',
      themeConfig: {
        nav: [
          { text: 'Home', link: '/en/' },
          { text: 'Docs', link: '/en/docs/getting-started/introduction' }
        ],
        outline: [2, 6],
        sidebar: [
          {
            text: 'Quick Start',
            collapsed: true,
            items: [
              { text: 'Introduction', link: '/en/docs/getting-started/introduction' },
              { text: 'Docker Quick Start', link: '/en/docs/getting-started/docker' }
            ]
          },
          {
            text: 'Guides',
            collapsed: true,
            items: [
              { text: 'Write a Recommendation Flow', link: '/en/docs/guides/recommendation-flow' },
              { text: 'Publish and Call an API', link: '/en/docs/guides/api' },
              { text: 'A/B Testing', link: '/en/docs/guides/ab-testing' },
              { text: 'Client Connections', link: '/en/docs/guides/clients' },
              { text: 'Connect Data Sources', link: '/en/docs/guides/data-sources' },
              { text: 'Train and Serve Models', link: '/en/docs/guides/model-lifecycle' },
              { text: 'Timeouts and Recovery', link: '/en/docs/guides/exception-recovery' }
            ]
          },
          {
            text: 'Reference',
            collapsed: true,
            items: [
              { text: 'SQL Syntax', link: '/en/docs/reference/sql' },
              { text: 'Architecture', link: '/en/docs/reference/architecture' },
              {
                text: 'UDF',
                collapsed: true,
                items: [
                  { text: 'UDF Overview', link: '/en/docs/reference/udf/' },
                  { text: 'Scalar Functions', link: '/en/docs/reference/udf/scalar-functions' },
                  { text: 'Table Functions', link: '/en/docs/reference/udf/table-functions' }
                ]
              },
              {
                text: 'Connector',
                collapsed: true,
                items: [
                  { text: 'Built-in Connectors', link: '/en/docs/reference/connectors/builtin-connectors' }
                ]
              },
              {
                text: 'Models',
                collapsed: true,
                items: [
                  { text: 'Model Overview', link: '/en/docs/reference/models/builtin-models' },
                  { text: 'TZRec', link: '/en/docs/reference/models/tzrec' },
                  { text: 'GBDT', link: '/en/docs/reference/models/gbdt' },
                  { text: 'Hugging Face', link: '/en/docs/reference/models/huggingface' }
                ]
              }
            ]
          },
          {
            text: 'Deployment and Operations',
            collapsed: true,
            items: [
              { text: 'Service Deployment', link: '/en/docs/operations/deployment' },
              { text: 'Observability', link: '/en/docs/operations/observability' }
            ]
          },
          {
            text: 'Performance Tests',
            collapsed: true,
            items: [
              { text: 'SQL Performance Test', link: '/en/docs/performance/sql-benchmark' },
              { text: 'Model Quality Test', link: '/en/docs/performance/model-benchmark' }
            ]
          },
          {
            text: 'Extension Development',
            collapsed: true,
            items: [
              { text: 'Development and Testing', link: '/en/docs/development/testing' },
              { text: 'Custom UDF', link: '/en/docs/development/custom-udf' },
              { text: 'Custom Connector', link: '/en/docs/development/custom-connector' },
              { text: 'Custom Model', link: '/en/docs/development/custom-model' }
            ]
          }
        ],
        socialLinks: [
          { icon: 'github', link: 'https://github.com/sqlrec/sqlrec' }
        ]
      }
    }
  }
})
