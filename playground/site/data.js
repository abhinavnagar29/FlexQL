// What the visitor can browse. app.js turns this into tables, so every answer comes from the engine.
export const HOME = 'https://abhinavnagar29.github.io';
export const GH = 'https://github.com/abhinavnagar29';
export const LINKEDIN = 'https://www.linkedin.com/in/abhinav-nagar-4426a7200';

export const projects = [
    { name: 'FlexQL', slug: 'flexql', repo: 'FlexQL', built: 'Feb to Mar 2026', tools: 'C++17, POSIX sockets, write-ahead log',
        what: 'A SQL database engine with its own wire protocol and write-ahead log. You are using it now.', result: '1.85 million rows inserted per second' },
    { name: 'OmniStream', slug: 'omnistream', repo: 'OmniStream', built: 'Apr to May 2026', tools: 'Node.js, PostgreSQL, pgvector, Redis Streams, LightGBM',
        what: 'A recommender across five kinds of content. It retrains itself, and rolls back if the new model ranks worse.', result: 'vector search made 17x faster' },
    { name: 'LinkVault', slug: 'linkvault', repo: 'Linkvault', built: 'Jan to Feb 2026, version 2 in Dec 2026', tools: 'React, Node.js, PostgreSQL, Google OAuth', live: 'https://linkvault-alpha.vercel.app',
        what: 'Share files and text through links that expire. Nine views means nine, even when everyone clicks at once.', result: '100 people race for 9 views, 9 get in' },
    { name: 'Lazy Planner', slug: 'lazy-planner', repo: 'LazyPlanner', built: 'Feb to Mar 2026', tools: 'LangGraph, Gemini, FastAPI, Google Calendar',
        what: 'A scheduling agent on your real calendar. The model proposes, code executes, and only after a clear yes.', result: '1 function can change your calendar' },
    { name: 'IndicLens', slug: 'indiclens', repo: 'IndicLens', built: 'May 2026 to now, M.Tech thesis', tools: 'Python, vLLM, Transformers, SLURM',
        what: 'A benchmark for whether language models understand India, not just its languages.', result: '4,869 questions on India, put to AI models' },
    { name: 'SimNet', slug: 'simnet', repo: 'SimNet', built: 'Mar to Apr 2026', tools: 'Python, discrete-event simulation, Flask', live: 'https://ndn-sdn-unified-simulator.onrender.com',
        what: 'Sends the same traffic over IP and Named Data Networking, to see where caching pays off.', result: '19.3% lower latency from caching' },
    { name: 'SyncText', slug: 'synctext', repo: 'SyncText', built: 'Oct to Nov 2025', tools: 'C++17, shared memory, message queues, CRDT',
        what: 'A text editor several people use at once. Their changes merge without anyone waiting for a lock.', result: 'many editors, one document, no locks' },
    { name: 'MyTerm', slug: 'myterm', repo: 'MyTerm-Custom-Linux-Terminal-Emulator', built: 'on GitHub since Jan 2026', tools: 'C, X11, Cairo, Pango',
        what: 'A tabbed terminal and shell for Linux, down to fork, exec and the pipes between them.', result: 'a terminal and shell with pipes and job control' },
    { name: 'NewsGauge', slug: 'newsgauge', repo: 'NewsGauge', built: 'Mar to Apr 2026', tools: 'PyTorch, DistilBERT, Captum, Streamlit', live: 'https://newsgauge.streamlit.app/',
        what: 'A fake-news classifier that starts from a Transformer written from scratch.', result: '81.1% F1 at spotting fake news' },
    { name: 'DermaSense', slug: 'dermasense', repo: 'DermaSense', built: 'Jun to Jul 2026', tools: 'PyTorch, ResNet50, DenseNet121, Grad-CAM', live: 'https://derma-sense.streamlit.app/',
        what: 'Sorts skin images into 22 conditions and shows what it looked at.', result: 'right condition in its top 3, 90.4% of the time' },
];

// What I can do, and the project that proves it. The profile's recording shows this table.
export const can = [
    ['build a database engine', 'FlexQL, 1.85 million rows inserted per second'],
    ['stop race conditions', 'LinkVault, 100 people race for 9 views, 9 get in'],
    ['make search fast', 'OmniStream, vector search made 17x faster'],
    ['keep an AI agent safe', 'Lazy Planner, 1 function can change a calendar'],
    ['measure what an LLM knows', 'IndicLens, 4,869 questions across 9 dimensions'],
    ['train and ship a model', 'NewsGauge, 81.1% F1, live for anyone to try'],
    ['simulate a network', 'SimNet, 19.3% lower latency from caching'],
    ['share memory without locks', 'SyncText, many editors, one document'],
    ['write a shell in C', 'MyTerm, down to fork, exec and pipes'],
];

const history = [
    ['Jan 2027', 'Teaching assistant for Agentic AI at IIT Kharagpur, starting'],
    ['Dec 2026', 'LinkVault version 2 goes live'],
    ['Aug to Nov 2026', 'Teaching assistant, Programming and Data Structures Lab, 100+ students'],
    ['Jun to Jul 2026', 'DermaSense'],
    ['May 2026 to now', 'IndicLens, my M.Tech thesis with Prof. Ritesh Sarkhel'],
    ['Apr to May 2026', 'OmniStream'],
    ['Mar to Apr 2026', 'SimNet and NewsGauge'],
    ['Feb to Mar 2026', 'FlexQL and Lazy Planner'],
    ['Jan to Feb 2026', 'LinkVault, and MyTerm goes on GitHub'],
    ['Oct to Nov 2025', 'SyncText'],
    ['2025', 'M.Tech in Computer Science begins at IIT Kharagpur'],
    ['2020 to 2024', 'B.Tech in Computer Science at Acropolis Institute, Indore'],
];
const skills = [
    ['Languages', 'C++, C, Python, JavaScript, SQL', 'FlexQL, MyTerm, IndicLens'],
    ['Systems', 'sockets, multithreading, POSIX IPC, lock-free structures', 'FlexQL, SyncText, MyTerm'],
    ['Databases', 'PostgreSQL, pgvector, Redis, SQLite, indexing, recovery', 'FlexQL, OmniStream, LinkVault'],
    ['Backend', 'Node.js, Express, FastAPI, React, Redis Streams, OAuth', 'OmniStream, LinkVault, Lazy Planner'],
    ['Machine learning', 'PyTorch, Transformers, LightGBM, two-tower retrieval', 'NewsGauge, DermaSense, OmniStream'],
    ['LLM engineering', 'vLLM, LangGraph, LLM evaluation, RAG', 'IndicLens, Lazy Planner, LinkVault'],
    ['Networking', 'TCP, Unix sockets, NDN, SDN, caching', 'SimNet, FlexQL'],
];

const rows = (list) => list.map((r) => `(${r.map((v) => (typeof v === 'number' ? v : `'${v}'`)).join(', ')})`).join(', ');
export const seed = [
    'CREATE TABLE ME (NAME VARCHAR(64), DOES VARCHAR(128), HOW VARCHAR(128), STUDIES VARCHAR(128), NOW VARCHAR(128), NEXT VARCHAR(128));',
    `INSERT INTO ME VALUES ${rows([['Abhinav Nagar', 'databases, backend systems and applied ML', 'I learn a system by building the layer underneath it', 'M.Tech CSE, IIT Kharagpur, 2025 to 2027', 'building IndicLens, my thesis', 'SDE and ML engineering roles from 2027']])};`,
    'CREATE TABLE ABHINAV (I_CAN VARCHAR(64), PROOF VARCHAR(96));',
    `INSERT INTO ABHINAV VALUES ${rows(can)};`,
    'CREATE TABLE PROJECTS (ID INT PRIMARY KEY, NAME VARCHAR(32), RESULT VARCHAR(64), WHAT VARCHAR(160), BUILT VARCHAR(64), TOOLS VARCHAR(96));',
    `INSERT INTO PROJECTS VALUES ${rows(projects.map((p, i) => [i + 1, p.name, p.result, p.what, p.built, p.tools]))};`,
    'CREATE TABLE HISTORY (ID INT PRIMARY KEY, YEARS VARCHAR(32), WHAT VARCHAR(128));',
    `INSERT INTO HISTORY VALUES ${rows(history.map((h, i) => [i + 1, ...h]))};`,
    'CREATE TABLE SKILLS (AREA VARCHAR(32), SKILLS VARCHAR(96), USED_IN VARCHAR(64));',
    `INSERT INTO SKILLS VALUES ${rows(skills)};`,
    'CREATE TABLE TOOLS (PROJECT_ID INT, TOOL VARCHAR(64));',
    `INSERT INTO TOOLS VALUES ${rows(projects.flatMap((p, i) => p.tools.split(', ').map((t) => [i + 1, t])))};`,
];
