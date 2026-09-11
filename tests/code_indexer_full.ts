/**
 * code_indexer_full.ts — 代码库启发式索引（完整版）
 * 
 * 三层索引架构：
 *   1. 函数级：单个函数的功能描述
 *   2. 模块级：整个文件/模块解决什么问题
 *   3. 架构级：项目的技术栈、设计模式、依赖关系
 * 
 * 用法：
 *   AIKE_LIB_PATH=../aike-sqlite/target/debug \
 *   ../aike/target/debug/aike -m code_indexer_full.ts ~/devel/zhuque index
 *   
 *   AIKE_LIB_PATH=../aike-sqlite/target/debug \
 *   ../aike/target/debug/aike -m code_indexer_full.ts ~/devel/zhuque search "如何实现GC"
 */

import { Database } from "./sqlite.aike";
import * as fs from "fs";
import * as llama from "llama";

// ============================================================================
// 配置
// ============================================================================

const MODEL_PATH = "/Users/johnray/workspace/demo_llm/models/qwen35/Qwen3.5-4B-Q4_K_M.gguf";
const SKIP_DIRS = ["node_modules", "target", ".git", "dist", "build"];
const PROJECT_PATH = process.argv[2] || "~/devel/zhuque";
const DB_PATH = `${PROJECT_PATH}/.code_index.db`;

// ============================================================================
// 嵌入模型初始化
// ============================================================================

console.log(`Loading model: ${MODEL_PATH}`);
const model = new llama.Model(MODEL_PATH);
const engine = llama.Engine.createEngine(model, {
  maxCompletionTokens: 8,
  contextSize: 512,
});

const DIM = engine.embed("test").length;
console.log(`Embedding dimension: ${DIM}`);

// ============================================================================
// LLM 客户端（用于生成语义描述）
// ============================================================================
//
// 【生产环境启用】
// 用 LLM 读代码，生成"这段代码做什么"的自然语言描述
//
// import { LlmClient } from "ai";
// 
// const llm = new LlmClient({
//   baseUrl: process.env.LLM_BASE_URL || "http://localhost:11434/v1",
//   apiKey: process.env.LLM_API_KEY || "ollama",
//   model: process.env.LLM_MODEL || "qwen3:latest",
//   maxTokens: 300,
//   timeout: 60,
// });

// ============================================================================
// LLM 描述生成函数（已注释，生产环境启用）
// ============================================================================
//
// /**
//  * 函数级描述：用 LLM 生成单个函数的功能描述
//  */
// async function generateFunctionDescription(
//   name: string,
//   kind: string,
//   signature: string,
//   code: string,
//   filePath: string
// ): Promise<string> {
//   const prompt = `你是一个代码分析专家。请用一句话描述以下代码的功能。
// 
// 文件: ${filePath}
// 类型: ${kind}
// 名称: ${name}
// 签名: ${signature}
// 
// 代码:
// \`\`\`
// ${code.slice(0, 1000)}
// \`\`\`
// 
// 要求：
// 1. 用中文回答
// 2. 只输出一句话描述
// 3. 描述要具体，说明这段代码"做什么"
// 4. 例如："解析 JSON 字符串并返回解析后的对象"
// 
// 描述：`;
// 
//   const response = await llm.chatOnce({
//     messages: [{ role: "user", content: prompt }],
//   });
// 
//   return response.choices[0]?.message?.content?.trim() || 
//          generateFunctionDescFallback(name, kind, signature);
// }
// 
// /**
//  * 模块级描述：用 LLM 分析整个文件，生成"这个模块解决什么问题"
//  */
// async function generateModuleDescription(
//   filePath: string,
//   fileContent: string,
//   functions: Array<{name: string, description: string}>
// ): Promise<string> {
//   const funcList = functions.map(f => `- ${f.name}: ${f.description}`).join("\n");
//   
//   const prompt = `你是一个代码架构专家。请分析以下代码文件，生成模块描述。
// 
// 文件: ${filePath}
// 
// 文件中的函数：
// ${funcList}
// 
// 文件内容（前2000字符）：
// \`\`\`
// ${fileContent.slice(0, 2000)}
// \`\`\`
// 
// 要求：
// 1. 用中文回答
// 2. 描述这个模块"解决什么问题"
// 3. 说明它的"核心职责"和"设计意图"
// 4. 说明它在整个项目中的"位置和作用"
// 5. 例如："这个模块实现了 JavaScript 引擎的字节码编译器，将 AST 转换为可执行的字节码指令"
// 
// 描述：`;
// 
//   const response = await llm.chatOnce({
//     messages: [{ role: "user", content: prompt }],
//   });
// 
//   return response.choices[0]?.message?.content?.trim() || 
//          filePath.split("/").pop() || "";
// }
// 
// /**
//  * 架构级描述：用 LLM 分析整个项目，生成架构概览
//  */
// async function generateArchitectureDescription(
//   projectPath: string,
//   modules: Array<{path: string, description: string}>,
//   dependencies: string[]
// ): Promise<string> {
//   const moduleList = modules.map(m => `- ${m.path}: ${m.description}`).join("\n");
//   const depList = dependencies.join(", ");
//   
//   const prompt = `你是一个软件架构专家。请分析以下项目，生成架构描述。
// 
// 项目路径: ${projectPath}
// 依赖: ${depList}
// 
// 模块列表：
// ${moduleList}
// 
// 要求：
// 1. 用中文回答
// 2. 描述这个项目"解决什么问题"
// 3. 说明它的"整体架构"和"核心设计"
// 4. 说明"主要的技术栈和设计模式"
// 5. 例如："这是一个 JavaScript 引擎，采用分层架构：解析器→字节码编译器→虚拟机。使用 Rust 编写，支持 GC、异步、模块系统"
// 
// 架构描述：`;
// 
//   const response = await llm.chatOnce({
//     messages: [{ role: "user", content: prompt }],
//   });
// 
//   return response.choices[0]?.message?.content?.trim() || "";
// }
// 
// /**
//  * 意图查询增强：用 LLM 理解用户意图，生成更好的搜索词
//  */
// async function enhanceQuery(userQuery: string): Promise<string[]> {
//   const prompt = `你是一个搜索专家。用户想在代码库中查找类似实现。
// 
// 用户意图: "${userQuery}"
// 
// 请生成 3-5 个相关的搜索关键词/短语，用逗号分隔。
// 例如：用户说"如何实现GC"，你输出："垃圾回收,内存管理,GC,自动内存释放,内存回收"
// 
// 搜索词：`;
// 
//   const response = await llm.chatOnce({
//     messages: [{ role: "user", content: prompt }],
//   });
// 
//   const text = response.choices[0]?.message?.content?.trim() || userQuery;
//   return text.split(/[,，]/).map(s => s.trim()).filter(Boolean);
// }

// ============================================================================
// 启发式描述生成（演示用）
// ============================================================================

function generateFunctionDescFallback(
  name: string,
  kind: string,
  signature: string
): string {
  let desc = `${kind} ${name}`;
  
  const nameLower = name.toLowerCase();
  
  if (nameLower.includes("create") || nameLower.includes("new") || nameLower.includes("build")) {
    desc += "，用于创建或构建对象";
  } else if (nameLower.includes("parse") || nameLower.includes("analyze")) {
    desc += "，用于解析或分析数据";
  } else if (nameLower.includes("execute") || nameLower.includes("run")) {
    desc += "，用于执行操作";
  } else if (nameLower.includes("validate") || nameLower.includes("check")) {
    desc += "，用于验证数据";
  } else if (nameLower.includes("transform") || nameLower.includes("convert")) {
    desc += "，用于转换数据格式";
  } else if (nameLower.includes("error") || nameLower.includes("throw")) {
    desc += "，用于处理错误情况";
  } else if (nameLower.includes("gc") || nameLower.includes("collect")) {
    desc += "，用于垃圾回收";
  } else if (nameLower.includes("alloc") || nameLower.includes("memory")) {
    desc += "，用于内存分配";
  } else if (nameLower.includes("eval") || nameLower.includes("exec")) {
    desc += "，用于代码执行";
  }
  
  if (signature.includes("async")) {
    desc += "，是异步操作";
  }
  if (signature.includes("pub")) {
    desc += "，是公开接口";
  }
  
  return desc;
}

function generateModuleDescFallback(filePath: string, functions: string[]): string {
  const fileName = filePath.split("/").pop() || "";
  const dirName = filePath.split("/").slice(-2, -1)[0] || "";
  
  let desc = `模块 ${fileName}，位于 ${dirName}/ 目录`;
  
  if (functions.length > 0) {
    desc += `，包含 ${functions.length} 个函数`;
  }
  
  const nameLower = fileName.toLowerCase();
  if (nameLower.includes("gc") || nameLower.includes("garbage")) {
    desc += "，负责垃圾回收";
  } else if (nameLower.includes("parse") || nameLower.includes("parser")) {
    desc += "，负责代码解析";
  } else if (nameLower.includes("bytecode") || nameLower.includes("compile")) {
    desc += "，负责字节码编译";
  } else if (nameLower.includes("vm") || nameLower.includes("runtime")) {
    desc += "，负责虚拟机运行时";
  } else if (nameLower.includes("error")) {
    desc += "，负责错误处理";
  } else if (nameLower.includes("value")) {
    desc += "，负责值类型处理";
  } else if (nameLower.includes("object")) {
    desc += "，负责对象系统";
  } else if (nameLower.includes("function")) {
    desc += "，负责函数处理";
  }
  
  return desc;
}

// ============================================================================
// 统一的描述生成入口
// ============================================================================

function generateFunctionDescription(
  name: string,
  kind: string,
  signature: string,
  code: string,
  filePath: string
): string {
  // 【生产环境】调用 LLM
  // return await generateFunctionDescriptionLLM(name, kind, signature, code, filePath);
  
  // 【演示环境】使用启发式
  return generateFunctionDescFallback(name, kind, signature);
}

function generateModuleDescription(
  filePath: string,
  fileContent: string,
  functions: Array<{name: string, description: string}>
): string {
  // 【生产环境】调用 LLM
  // return await generateModuleDescriptionLLM(filePath, fileContent, functions);
  
  // 【演示环境】使用启发式
  return generateModuleDescFallback(filePath, functions.map(f => f.name));
}

// ============================================================================
// 数据库初始化
// ============================================================================

const db = new Database(DB_PATH);

// 创建函数级表
try {
  await db.execute(`
    CREATE VIRTUAL TABLE code_blocks USING vec0(
      id INTEGER PRIMARY KEY,
      file_path TEXT,
      name TEXT,
      kind TEXT,
      description TEXT,
      code TEXT,
      embedding float[${DIM}]
    )
  `);
  console.log("Created code_blocks table");
} catch (e) {
  console.log("Using existing code_blocks table");
}

// 创建模块级表
try {
  await db.execute(`
    CREATE VIRTUAL TABLE module_index USING vec0(
      id INTEGER PRIMARY KEY,
      file_path TEXT,
      module_name TEXT,
      description TEXT,
      function_count INTEGER,
      functions TEXT,
      embedding float[${DIM}]
    )
  `);
  console.log("Created module_index table");
} catch (e) {
  console.log("Using existing module_index table");
}

// 创建架构级表
try {
  await db.execute(`
    CREATE VIRTUAL TABLE architecture_index USING vec0(
      id INTEGER PRIMARY KEY,
      project_path TEXT,
      project_name TEXT,
      description TEXT,
      tech_stack TEXT,
      modules TEXT,
      dependencies TEXT,
      embedding float[${DIM}]
    )
  `);
  console.log("Created architecture_index table");
} catch (e) {
  console.log("Using existing architecture_index table");
}

// ============================================================================
// 项目扫描
// ============================================================================

async function scanRustFiles(dir: string): Promise<string[]> {
  const files: string[] = [];
  const entries = await fs.readDir(dir);
  
  for (const entry of entries) {
    if (entry.isDirectory && !SKIP_DIRS.includes(entry.name) && !entry.name.startsWith(".")) {
      files.push(...await scanRustFiles(`${dir}/${entry.name}`));
    } else if (entry.isFile && entry.name.endsWith(".rs")) {
      files.push(`${dir}/${entry.name}`);
    }
  }
  return files;
}

// ============================================================================
// 代码解析
// ============================================================================

interface CodeBlock {
  name: string;
  kind: string;
  signature: string;
  code: string;
  startLine: number;
  endLine: number;
}

function extractCodeBlocks(content: string): CodeBlock[] {
  const blocks: CodeBlock[] = [];
  const lines = content.split("\n");
  
  let inBlock = false;
  let blockName = "";
  let blockKind = "";
  let blockSignature = "";
  let blockCode = "";
  let braceCount = 0;
  let startLine = 0;
  
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    
    const funcMatch = line.match(/^(?:pub\s+)?(?:async\s+)?fn\s+(\w+)/);
    if (funcMatch && !inBlock) {
      inBlock = true;
      blockName = funcMatch[1];
      blockKind = "function";
      blockSignature = line.trim();
      blockCode = line + "\n";
      braceCount = 0;
      startLine = i + 1;
    }
    
    const structMatch = line.match(/^(?:pub\s+)?struct\s+(\w+)/);
    if (structMatch && !inBlock) {
      inBlock = true;
      blockName = structMatch[1];
      blockKind = "struct";
      blockSignature = line.trim();
      blockCode = line + "\n";
      braceCount = 0;
      startLine = i + 1;
    }
    
    if (inBlock) {
      braceCount += (line.match(/{/g) || []).length;
      braceCount -= (line.match(/}/g) || []).length;
      
      if (!funcMatch && !structMatch) {
        blockCode += line + "\n";
      }
      
      if (braceCount <= 0 && blockCode.includes("{")) {
        blocks.push({
          name: blockName,
          kind: blockKind,
          signature: blockSignature,
          code: blockCode,
          startLine: startLine,
          endLine: i + 1,
        });
        inBlock = false;
        blockCode = "";
      }
    }
  }
  
  return blocks;
}

// ============================================================================
// 索引
// ============================================================================

async function indexProject(projectPath: string): Promise<void> {
  console.log(`\n🔍 扫描项目: ${projectPath}`);
  const files = await scanRustFiles(projectPath);
  console.log(`📁 找到 ${files.length} 个 Rust 文件\n`);
  
  let totalFunctions = 0;
  let totalModules = 0;
  const allModules: Array<{path: string, description: string}> = [];
  
  // 第一层：函数级索引
  console.log("📝 第一层：函数级索引");
  for (let i = 0; i < Math.min(files.length, 100); i++) {
    const file = files[i];
    const content = await fs.readText(file);
    const relativePath = file.replace(projectPath + "/", "");
    
    const blocks = extractCodeBlocks(content);
    const functionDescriptions: Array<{name: string, description: string}> = [];
    
    for (const block of blocks) {
      const description = generateFunctionDescription(
        block.name,
        block.kind,
        block.signature,
        block.code,
        relativePath
      );
      
      const embedText = `${block.kind} ${block.name}: ${description}`;
      const embedding = engine.embed(embedText);
      
      await db.execute(
        "INSERT INTO code_blocks (file_path, name, kind, description, code, embedding) VALUES (?, ?, ?, ?, ?, ?)",
        relativePath,
        block.name,
        block.kind,
        description,
        block.code.slice(0, 2000),
        JSON.stringify(embedding)
      );
      
      functionDescriptions.push({ name: block.name, description });
      totalFunctions++;
    }
    
    // 第二层：模块级索引
    if (blocks.length > 0) {
      const moduleDescription = generateModuleDescription(
        relativePath,
        content,
        functionDescriptions
      );
      
      const moduleEmbedText = `模块 ${relativePath}: ${moduleDescription}`;
      const moduleEmbedding = engine.embed(moduleEmbedText);
      
      await db.execute(
        "INSERT INTO module_index (file_path, module_name, description, function_count, functions, embedding) VALUES (?, ?, ?, ?, ?, ?)",
        relativePath,
        relativePath.split("/").pop() || "",
        moduleDescription,
        blocks.length,
        functionDescriptions.map(f => f.name).join(", "),
        JSON.stringify(moduleEmbedding)
      );
      
      allModules.push({ path: relativePath, description: moduleDescription });
      totalModules++;
    }
    
    if ((i + 1) % 10 === 0) {
      console.log(`  [${i + 1}/${files.length}] 已处理 ${relativePath.split("/").pop()}`);
    }
  }
  
  // 第三层：架构级索引
  console.log("\n🏗️ 第三层：架构级索引");
  const projectName = projectPath.split("/").pop() || "";
  
  // 简单的架构描述生成
  const techStack = ["Rust", "JavaScript Engine", "Bytecode VM", "GC"];
  const archDescription = `项目 ${projectName}，${allModules.length} 个模块，${totalFunctions} 个函数。这是一个用 Rust 编写的 JavaScript 引擎，包含解析器、字节码编译器、虚拟机运行时和垃圾回收器。`;
  
  const archEmbedText = `项目 ${projectName}: ${archDescription}`;
  const archEmbedding = engine.embed(archEmbedText);
  
  await db.execute(
    "INSERT INTO architecture_index (project_path, project_name, description, tech_stack, modules, dependencies, embedding) VALUES (?, ?, ?, ?, ?, ?, ?)",
    projectPath,
    projectName,
    archDescription,
    techStack.join(", "),
    allModules.slice(0, 20).map(m => m.path).join(", "),
    "",
    JSON.stringify(archEmbedding)
  );
  
  console.log(`\n✅ 索引完成！`);
  console.log(`   函数级: ${totalFunctions} 个`);
  console.log(`   模块级: ${totalModules} 个`);
  console.log(`   架构级: 1 个项目`);
}

// ============================================================================
// 搜索
// ============================================================================

interface SearchResult {
  name: string;
  kind: string;
  file_path: string;
  description: string;
  distance: number;
  code_preview?: string;
  function_count?: number;
  functions?: string;
  tech_stack?: string;
  modules?: string;
}

async function searchByIntent(
  query: string, 
  level: "function" | "module" | "architecture" | "all" = "all",
  limit: number = 5
): Promise<{
  functions: SearchResult[];
  modules: SearchResult[];
  architecture: SearchResult[];
}> {
  const queryVec = engine.embed(query);
  const results: {
    functions: SearchResult[];
    modules: SearchResult[];
    architecture: SearchResult[];
  } = { functions: [], modules: [], architecture: [] };
  
  // 搜索函数级
  if (level === "function" || level === "all") {
    for await (const row of db.query<SearchResult>(
      `SELECT name, kind, file_path, description, distance, code as code_preview
       FROM code_blocks 
       WHERE embedding MATCH ? 
       ORDER BY distance 
       LIMIT ?`,
      JSON.stringify(queryVec),
      limit
    )) {
      results.functions.push({
        ...row,
        code_preview: row.code_preview?.slice(0, 200) + "..." || "",
      });
    }
  }
  
  // 搜索模块级
  if (level === "module" || level === "all") {
    for await (const row of db.query<SearchResult>(
      `SELECT module_name as name, file_path, description, distance, function_count, functions
       FROM module_index 
       WHERE embedding MATCH ? 
       ORDER BY distance 
       LIMIT ?`,
      JSON.stringify(queryVec),
      limit
    )) {
      results.modules.push(row);
    }
  }
  
  // 搜索架构级
  if (level === "architecture" || level === "all") {
    for await (const row of db.query<SearchResult>(
      `SELECT project_name as name, description, distance, tech_stack, modules
       FROM architecture_index 
       WHERE embedding MATCH ? 
       ORDER BY distance 
       LIMIT ?`,
      JSON.stringify(queryVec),
      limit
    )) {
      results.architecture.push(row);
    }
  }
  
  return results;
}

// ============================================================================
// 主程序
// ============================================================================

function printUsage() {
  console.log(`
代码库启发式索引（完整版）

用法：
  aike -m code_indexer_full.ts <项目路径> <命令> [参数]

命令：
  index                              索引项目代码（三层）
  search <查询> [level]              搜索代码
    level: function | module | architecture | all (默认 all)

示例：
  aike -m code_indexer_full.ts ~/devel/zhuque index
  aike -m code_indexer_full.ts ~/devel/zhuque search "如何实现GC"
  aike -m code_indexer_full.ts ~/devel/zhuque search "字节码编译" module
  aike -m code_indexer_full.ts ~/devel/zhuque search "整体架构" architecture
  `);
}

async function main() {
  const args = process.argv.slice(2);
  
  if (args.length < 2) {
    printUsage();
    process.exit(1);
  }
  
  const command = args[1];
  
  switch (command) {
    case "index":
      await indexProject(PROJECT_PATH);
      break;
      
    case "search": {
      const query = args.slice(2).filter(a => !["function", "module", "architecture", "all"].includes(a)).join(" ");
      const level = args.find(a => ["function", "module", "architecture", "all"].includes(a)) as any || "all";
      
      if (!query) {
        console.error("❌ 请提供搜索查询");
        process.exit(1);
      }
      
      console.log(`\n🔍 搜索意图: "${query}" (层级: ${level})`);
      
      const results = await searchByIntent(query, level, 5);
      
      // 显示函数级结果
      if (results.functions.length > 0) {
        console.log(`\n📋 函数级结果 (${results.functions.length} 个)：\n`);
        for (let i = 0; i < results.functions.length; i++) {
          const r = results.functions[i];
          console.log(`  ${i + 1}. ${r.name} (${r.kind})`);
          console.log(`     文件: ${r.file_path}`);
          console.log(`     描述: ${r.description}`);
          console.log(`     相似度: ${(1 - r.distance).toFixed(3)}`);
          if (r.code_preview) {
            console.log(`     代码: ${r.code_preview}`);
          }
          console.log("");
        }
      }
      
      // 显示模块级结果
      if (results.modules.length > 0) {
        console.log(`\n📦 模块级结果 (${results.modules.length} 个)：\n`);
        for (let i = 0; i < results.modules.length; i++) {
          const r = results.modules[i];
          console.log(`  ${i + 1}. ${r.name}`);
          console.log(`     文件: ${r.file_path}`);
          console.log(`     描述: ${r.description}`);
          console.log(`     函数数: ${r.function_count}`);
          console.log(`     函数列表: ${r.functions}`);
          console.log(`     相似度: ${(1 - r.distance).toFixed(3)}`);
          console.log("");
        }
      }
      
      // 显示架构级结果
      if (results.architecture.length > 0) {
        console.log(`\n🏗️ 架构级结果 (${results.architecture.length} 个)：\n`);
        for (let i = 0; i < results.architecture.length; i++) {
          const r = results.architecture[i];
          console.log(`  ${i + 1}. ${r.name}`);
          console.log(`     描述: ${r.description}`);
          console.log(`     技术栈: ${r.tech_stack}`);
          console.log(`     相似度: ${(1 - r.distance).toFixed(3)}`);
          console.log("");
        }
      }
      
      if (results.functions.length === 0 && results.modules.length === 0 && results.architecture.length === 0) {
        console.log("\n未找到结果，请先运行 index 命令");
      }
      break;
    }
    
    default:
      console.error(`❌ 未知命令: ${command}`);
      printUsage();
      process.exit(1);
  }
}

// ============================================================================
// 清理
// ============================================================================

main()
  .then(() => {
    engine.dispose();
    db.close();
    console.log("Done.");
    process.exit(0);
  })
  .catch(err => {
    console.error("❌ 错误:", err);
    engine.dispose();
    db.close();
    process.exit(1);
  });
