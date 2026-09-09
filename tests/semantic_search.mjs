// semantic_search.mjs — 真实文本嵌入 + sqlite-vec 语义搜索示例
//
// 用法: AIKE_LIB_PATH=... AIKE_LLAMA_LIB_PATH=... aike -m tests/semantic_search.mjs
//
// 依赖: sqlite (aike-sqlite) + llama (aike-llama)

import { Database } from "./sqlite.aike";
import * as llama from "llama";

const MODEL_PATH =
  process.env.AIKE_LLAMA_MODEL ??
  "/Users/johnray/workspace/demo_llm/models/qwen35/Qwen3.5-4B-Q4_K_M.gguf";

// ── 1. 初始化模型 ──
console.log(`Loading model: ${MODEL_PATH}`);
const model = new llama.Model(MODEL_PATH);
const engine = llama.Engine.createEngine(model, {
  maxCompletionTokens: 8,
  contextSize: 512,
});

// 获取嵌入维度
const testVec = engine.embed("test");
const DIM = testVec.length;
console.log(`Embedding dimension: ${DIM}`);

// ── 2. 初始化 sqlite-vec 数据库 ──
const db = new Database(":memory:");
await db.execute(
  `CREATE VIRTUAL TABLE documents USING vec0(
    id INTEGER PRIMARY KEY,
    title TEXT,
    content TEXT,
    embedding float[${DIM}]
  )`,
);

// ── 3. 文档数据 ──
const docs = [
  {
    title: "Rust 所有权",
    content:
      "Rust 通过所有权系统在编译时管理内存，无需垃圾回收。每个值有唯一的所有者，值在所有者离开作用域时自动释放。",
  },
  {
    title: "SQLite 向量搜索",
    content:
      "sqlite-vec 是 SQLite 扩展，支持在数据库中存储和查询向量，实现 KNN 近邻搜索。",
  },
  {
    title: "JavaScript 异步编程",
    content:
      "JavaScript 使用 Promise 和 async/await 处理异步操作，单线程事件循环模型避免了多线程竞争问题。",
  },
  {
    title: "Python 数据分析",
    content:
      "Python 的 pandas 和 numpy 库广泛用于数据清洗、统计分析和可视化，是数据科学的主流工具。",
  },
  {
    title: "深度学习基础",
    content:
      "神经网络通过反向传播算法调整权重，卷积神经网络在图像识别任务中表现优异。",
  },
  {
    title: "量子计算简介",
    content:
      "量子计算利用量子比特的叠加和纠缠特性，理论上可以指数级加速特定问题的求解。",
  },
  {
    title: "PostgreSQL 数据库",
    content:
      "PostgreSQL 是功能最丰富的开源关系型数据库，支持 JSON、全文搜索、地理空间索引等高级特性。",
  },
  {
    title: "Docker 容器化",
    content:
      "Docker 将应用及其依赖打包成容器镜像，实现跨环境一致部署，是微服务架构的基础设施。",
  },
  {
    title: "Git 版本控制",
    content:
      "Git 分布式版本控制系统支持分支管理和协作开发，是现代软件开发的必备工具。",
  },
  {
    title: "Kubernetes 编排",
    content:
      "Kubernetes 自动化容器的部署、扩展和管理，是云原生应用的核心编排平台。",
  },
];

// ── 4. 嵌入并入库 ──
console.log(`\nIndexing ${docs.length} documents...`);

for (let i = 0; i < docs.length; i++) {
  const doc = docs[i];
  const text = `${doc.title}。${doc.content}`;
  const embedding = engine.embed(text);
  // sqlite-vec 直接接受 JSON 字符串
  await db.execute(
    "INSERT INTO documents (id, title, content, embedding) VALUES (?, ?, ?, ?)",
    i + 1,
    doc.title,
    doc.content,
    JSON.stringify(embedding),
  );
  console.log(`  [${i + 1}/${docs.length}] ${doc.title}`);
}
console.log("Indexing complete.\n");

// ── 5. 语义搜索 ──
async function search(query, topK = 3) {
  const queryVec = engine.embed(query);
  const results = [];
  for await (const row of db.query(
    `SELECT id, title, content, distance
     FROM documents
     WHERE embedding MATCH ?
     ORDER BY distance
     LIMIT ?`,
    JSON.stringify(queryVec),
    topK,
  )) {
    results.push(row);
  }
  return results;
}

// ── 6. 测试搜索 ──
const queries = [
  "如何管理程序内存",
  "容器部署技术",
  "人工智能和神经网络",
  "版本管理和团队协作",
];

for (const q of queries) {
  console.log(`Query: "${q}"`);
  console.log("─".repeat(50));
  const results = await search(q, 3);
  for (const r of results) {
    console.log(`  [dist=${r.distance.toFixed(4)}] ${r.title}`);
    console.log(`    ${r.content.slice(0, 60)}...`);
  }
  console.log();
}

engine.dispose();
db.close();
console.log("Done.");
process.exit(0);
