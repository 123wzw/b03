let scene, camera, renderer, controls;
let schedulerNode, workerNodes = [], taskNodes = [];
let selectedNode = null, isDragging = false, dragPlane;
let tasks = new Map();
let ws;
let workerStatuses = new Map();
let taskLogs = new Map();
let lastRefresh = 0;

const nodePositions = {
    scheduler: { x: 0, y: 2, z: 0 },
    workers: [
        { x: -4, y: 0, z: 2 },
        { x: 4, y: 0, z: 2 },
        { x: 0, y: 0, z: -3 }
    ]
};

function init() {
    scene = new THREE.Scene();
    scene.background = new THREE.Color(0x1a1a2e);

    camera = new THREE.PerspectiveCamera(60, window.innerWidth / window.innerHeight, 0.1, 1000);
    camera.position.set(0, 8, 12);

    renderer = new THREE.WebGLRenderer({ antialias: true });
    renderer.setSize(window.innerWidth, window.innerHeight);
    renderer.shadowMap.enabled = true;
    document.getElementById('container').appendChild(renderer.domElement);

    controls = new THREE.OrbitControls(camera, renderer.domElement);
    controls.enableDamping = true;
    controls.dampingFactor = 0.05;

    addLights();
    createGrid();
    createNodes();
    dragPlane = new THREE.Plane(new THREE.Vector3(0, 1, 0), 0);

    setupEventListeners();
    connectWebSocket();
    startPeriodicRefresh();
    animate();
}

function addLights() {
    const ambientLight = new THREE.AmbientLight(0x404040, 0.6);
    scene.add(ambientLight);

    const directionalLight = new THREE.DirectionalLight(0xffffff, 0.8);
    directionalLight.position.set(10, 20, 10);
    directionalLight.castShadow = true;
    scene.add(directionalLight);
}

function createGrid() {
    const gridHelper = new THREE.GridHelper(20, 20, 0x444444, 0x333333);
    scene.add(gridHelper);
}

function createNodes() {
    schedulerNode = createNode('调度器', 0x2196F3, nodePositions.scheduler);
    scene.add(schedulerNode);

    for (let i = 0; i < 3; i++) {
        const worker = createNode(`Worker-${i + 1}`, 0x4CAF50, nodePositions.workers[i]);
        worker.userData.workerId = `worker-${i + 1}`;
        workerNodes.push(worker);
        scene.add(worker);
        createConnection(schedulerNode, worker);
        workerStatuses.set(`worker-${i + 1}`, { load: 0, maxLoad: 2, status: 'IDLE' });
    }

    updateWorkerStatusDisplay();
}

function createNode(label, color, position) {
    const group = new THREE.Group();

    const geometry = new THREE.SphereGeometry(0.6, 32, 32);
    const material = new THREE.MeshPhongMaterial({ color, emissive: color, emissiveIntensity: 0.2 });
    const sphere = new THREE.Mesh(geometry, material);
    sphere.castShadow = true;
    sphere.name = 'mainSphere';
    group.add(sphere);

    const ringGeometry = new THREE.RingGeometry(0.7, 0.8, 32);
    const ringMaterial = new THREE.MeshBasicMaterial({ color, side: THREE.DoubleSide, transparent: true, opacity: 0.5 });
    const ring = new THREE.Mesh(ringGeometry, ringMaterial);
    ring.rotation.x = -Math.PI / 2;
    ring.position.y = -0.55;
    ring.name = 'ring';
    group.add(ring);

    const canvas = document.createElement('canvas');
    const ctx = canvas.getContext('2d');
    canvas.width = 512;
    canvas.height = 128;
    ctx.fillStyle = 'white';
    ctx.font = 'bold 28px Arial';
    ctx.textAlign = 'center';
    ctx.fillText(label, 256, 50);
    ctx.font = '20px Arial';
    ctx.fillStyle = '#aaa';
    ctx.fillText('状态: 空闲', 256, 90);

    const texture = new THREE.CanvasTexture(canvas);
    const labelMaterial = new THREE.SpriteMaterial({ map: texture });
    const labelSprite = new THREE.Sprite(labelMaterial);
    labelSprite.position.y = 1.4;
    labelSprite.scale.set(2.5, 0.6, 1);
    labelSprite.name = 'label';
    group.add(labelSprite);

    group.position.set(position.x, position.y, position.z);
    group.userData = { label, isWorker: label.startsWith('Worker') };

    return group;
}

function updateWorkerNodeStatus(workerId, status, load, maxLoad) {
    const workerIndex = parseInt(workerId.split('-')[1]) - 1;
    if (workerIndex >= 0 && workerIndex < workerNodes.length) {
        const worker = workerNodes[workerIndex];
        const isBusy = status === 'BUSY' || load >= maxLoad;
        const newColor = isBusy ? 0xFF9800 : 0x4CAF50;
        const statusText = isBusy ? '忙碌' : '空闲';

        worker.children.forEach(child => {
            if (child.name === 'mainSphere' || child.name === 'ring') {
                child.material.color.setHex(newColor);
                if (child.material.emissive) {
                    child.material.emissive.setHex(newColor);
                }
            }
        });

        const labelSprite = worker.children.find(c => c.name === 'label');
        if (labelSprite) {
            const canvas = document.createElement('canvas');
            const ctx = canvas.getContext('2d');
            canvas.width = 512;
            canvas.height = 128;
            ctx.fillStyle = 'white';
            ctx.font = 'bold 28px Arial';
            ctx.textAlign = 'center';
            ctx.fillText(worker.userData.label, 256, 50);
            ctx.font = '20px Arial';
            ctx.fillStyle = isBusy ? '#FF9800' : '#4CAF50';
            ctx.fillText(`状态: ${statusText} (${load}/${maxLoad})`, 256, 90);

            const texture = new THREE.CanvasTexture(canvas);
            labelSprite.material.map = texture;
            labelSprite.material.needsUpdate = true;
        }

        workerStatuses.set(workerId, { load, maxLoad, status: isBusy ? 'BUSY' : 'IDLE' });
    }
}

function updateWorkerStatusDisplay() {
    const list = document.getElementById('workerStatusList');
    list.innerHTML = '';

    workerStatuses.forEach((status, workerId) => {
        const div = document.createElement('div');
        div.className = `worker-status ${status.status.toLowerCase()}`;
        div.innerHTML = `
            <span><strong>${workerId}</strong></span>
            <span>${status.load}/${status.maxLoad} 任务</span>
        `;
        list.appendChild(div);
    });
}

function createConnection(from, to) {
    const points = [];
    points.push(from.position.clone());
    const mid = new THREE.Vector3().addVectors(from.position, to.position).multiplyScalar(0.5);
    mid.y += 1;
    points.push(mid);
    points.push(to.position.clone());

    const curve = new THREE.QuadraticBezierCurve3(points[0], points[1], points[2]);
    const geometry = new THREE.TubeGeometry(curve, 20, 0.05, 8, false);
    const material = new THREE.MeshPhongMaterial({ color: 0x666666, transparent: true, opacity: 0.6 });
    const tube = new THREE.Mesh(geometry, material);
    scene.add(tube);
}

function createTaskNode(taskId, taskType, priority) {
    const group = new THREE.Group();

    const geometry = new THREE.OctahedronGeometry(0.3);
    let color;
    switch (priority) {
        case '高':
        case 'high':
            color = 0xf44336;
            break;
        case '中':
        case 'medium':
            color = 0x9C27B0;
            break;
        case '低':
        case 'low':
            color = 0x4CAF50;
            break;
        default:
            color = taskType === '3D_RENDER' ? 0xFF6B6B : taskType === 'AI_INFERENCE' ? 0x4ECDC4 : 0x9C27B0;
    }

    const material = new THREE.MeshPhongMaterial({ color, emissive: color, emissiveIntensity: 0.3 });
    const octahedron = new THREE.Mesh(geometry, material);
    group.add(octahedron);

    const canvas = document.createElement('canvas');
    const ctx = canvas.getContext('2d');
    canvas.width = 128;
    canvas.height = 32;
    ctx.fillStyle = 'white';
    ctx.font = '12px Arial';
    ctx.textAlign = 'center';
    ctx.fillText(taskId.substr(0, 8), 64, 22);

    const texture = new THREE.CanvasTexture(canvas);
    const labelMaterial = new THREE.SpriteMaterial({ map: texture });
    const labelSprite = new THREE.Sprite(labelMaterial);
    labelSprite.position.y = 0.6;
    labelSprite.scale.set(1, 0.25, 1);
    group.add(labelSprite);

    const angle = Math.random() * Math.PI * 2;
    const radius = 1.5 + Math.random();
    group.position.set(
        Math.cos(angle) * radius,
        3 + Math.random(),
        Math.sin(angle) * radius
    );

    group.userData = { taskId, taskType, priority, isTask: true };
    tasks.set(taskId, { node: group, status: 'PENDING', progress: 0, priority, taskType });
    taskNodes.push(group);
    scene.add(group);

    return group;
}

function animateTaskToWorker(taskId, workerId) {
    const task = tasks.get(taskId);
    if (!task) return;

    const workerIndex = parseInt(workerId.split('-')[1]) - 1;
    if (workerIndex >= 0 && workerIndex < workerNodes.length) {
        const targetPos = workerNodes[workerIndex].position.clone();
        targetPos.y += 1.5;
        animatePosition(task.node, targetPos);
    }
}

function animatePosition(object, target, duration = 1000) {
    const start = object.position.clone();
    const startTime = Date.now();

    function update() {
        const elapsed = Date.now() - startTime;
        const t = Math.min(elapsed / duration, 1);
        const easeT = 1 - Math.pow(1 - t, 3);

        object.position.lerpVectors(start, target, easeT);

        if (t < 1) {
            requestAnimationFrame(update);
        }
    }
    update();
}

function setupEventListeners() {
    window.addEventListener('resize', onWindowResize);

    const raycaster = new THREE.Raycaster();
    const mouse = new THREE.Vector2();

    renderer.domElement.addEventListener('mousedown', (e) => {
        mouse.x = (e.clientX / window.innerWidth) * 2 - 1;
        mouse.y = -(e.clientY / window.innerHeight) * 2 + 1;

        raycaster.setFromCamera(mouse, camera);
        const intersects = raycaster.intersectObjects([...workerNodes, schedulerNode], true);

        if (intersects.length > 0) {
            selectedNode = intersects[0].object.parent;
            isDragging = true;
            controls.enabled = false;
        }
    });

    renderer.domElement.addEventListener('mousemove', (e) => {
        if (!isDragging || !selectedNode) return;

        mouse.x = (e.clientX / window.innerWidth) * 2 - 1;
        mouse.y = -(e.clientY / window.innerHeight) * 2 + 1;

        raycaster.setFromCamera(mouse, camera);
        const intersectPoint = new THREE.Vector3();
        raycaster.ray.intersectPlane(dragPlane, intersectPoint);

        if (intersectPoint) {
            selectedNode.position.x = intersectPoint.x;
            selectedNode.position.z = intersectPoint.z;
        }
    });

    renderer.domElement.addEventListener('mouseup', () => {
        isDragging = false;
        selectedNode = null;
        controls.enabled = true;
    });
}

function onWindowResize() {
    camera.aspect = window.innerWidth / window.innerHeight;
    camera.updateProjectionMatrix();
    renderer.setSize(window.innerWidth, window.innerHeight);
}

function connectWebSocket() {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    ws = new WebSocket(`${protocol}//${window.location.host}/ws`);

    ws.onopen = () => {
        document.getElementById('status').textContent = '连接状态: 已连接 | 说明: 鼠标拖拽旋转, 滚轮缩放, 拖拽节点';
    };

    ws.onmessage = (event) => {
        try {
            const msg = JSON.parse(event.data);
            handleWebSocketMessage(msg);
        } catch (e) {
            console.error('Parse error:', e);
        }
    };

    ws.onclose = () => {
        document.getElementById('status').textContent = '连接状态: 已断开, 5秒后重试';
        setTimeout(connectWebSocket, 5000);
    };
}

function handleWebSocketMessage(msg) {
    switch (msg.type) {
        case 'NEW_TASK':
            createTaskNode(msg.data.taskId, msg.data.taskType, msg.data.priority || 'medium');
            updateTaskList();
            break;
        case 'TASK_ASSIGNED':
            animateTaskToWorker(msg.data.taskId, msg.data.workerId);
            if (tasks.has(msg.data.taskId)) {
                tasks.get(msg.data.taskId).status = 'ASSIGNED';
                tasks.get(msg.data.taskId).workerId = msg.data.workerId;
            }
            updateTaskList();
            break;
        case 'TASK_PROGRESS':
            if (tasks.has(msg.data.taskId)) {
                tasks.get(msg.data.taskId).progress = msg.data.progress;
                tasks.get(msg.data.taskId).status = 'RUNNING';
                updateTaskList();
                pulseTaskNode(msg.data.taskId);
            }
            break;
        case 'TASK_COMPLETED':
            if (tasks.has(msg.data.taskId)) {
                tasks.get(msg.data.taskId).status = msg.data.status;
                const taskNode = tasks.get(msg.data.taskId).node;
                animatePosition(taskNode, new THREE.Vector3(
                    taskNode.position.x,
                    5,
                    taskNode.position.z
                ), 500);
                setTimeout(() => {
                    scene.remove(taskNode);
                    taskNodes = taskNodes.filter(n => n !== taskNode);
                    tasks.delete(msg.data.taskId);
                    updateTaskList();
                }, 1000);
            }
            break;
        case 'TASK_LOG':
            if (!taskLogs.has(msg.data.taskId)) {
                taskLogs.set(msg.data.taskId, []);
            }
            taskLogs.get(msg.data.taskId).push(msg.data.log);
            break;
        case 'WORKER_STATUS_UPDATE':
            if (msg.data && Array.isArray(msg.data)) {
                msg.data.forEach(worker => {
                    updateWorkerNodeStatus(
                        worker.workerId,
                        worker.status,
                        parseInt(worker.load),
                        parseInt(worker.maxLoad)
                    );
                });
                updateWorkerStatusDisplay();
            }
            break;
    }
}

function pulseTaskNode(taskId) {
    if (!tasks.has(taskId)) return;
    const node = tasks.get(taskId).node;
    const mesh = node.children[0];
    mesh.scale.set(1.2, 1.2, 1.2);
    setTimeout(() => mesh.scale.set(1, 1, 1), 200);
}

function updateTaskList() {
    const list = document.getElementById('taskList');
    list.innerHTML = '';

    const sortedTasks = Array.from(tasks.entries()).sort((a, b) => {
        const priorityOrder = { '高': 3, 'high': 3, '中': 2, 'medium': 2, '低': 1, 'low': 1 };
        const p1 = priorityOrder[a[1].priority] || 2;
        const p2 = priorityOrder[b[1].priority] || 2;
        return p2 - p1;
    });

    sortedTasks.forEach(([id, task]) => {
        const div = document.createElement('div');
        const priorityClass = task.priority === '高' || task.priority === 'high' ? 'high' :
                              task.priority === '低' || task.priority === 'low' ? 'low' : 'medium';
        div.className = `task-item ${priorityClass}`;
        div.onclick = () => showTaskLogs(id);

        const priorityLabel = task.priority === '高' || task.priority === 'high' ? '高' :
                             task.priority === '低' || task.priority === 'low' ? '低' : '中';

        div.innerHTML = `
            <div>
                <strong>${id.substr(0, 8)}...</strong>
                <span class="priority-tag priority-${priorityClass}">${priorityLabel}</span>
                <div style="margin-top: 4px; font-size: 11px; color: #aaa;">
                    ${task.status} ${task.workerId ? `@ ${task.workerId}` : ''}
                </div>
            </div>
            <div class="progress-bar">
                <div class="progress-fill" style="width: ${task.progress}%"></div>
            </div>
        `;
        list.appendChild(div);
    });
}

async function fetchWorkerStatus() {
    try {
        const response = await fetch('/api/v1/workers');
        const result = await response.json();
        if (result.success && result.data) {
            result.data.forEach(worker => {
                updateWorkerNodeStatus(
                    worker.workerId,
                    worker.status,
                    parseInt(worker.load),
                    parseInt(worker.maxLoad)
                );
            });
            updateWorkerStatusDisplay();
        }
    } catch (e) {
        console.error('Failed to fetch worker status:', e);
    }
}

async function fetchAllTasks() {
    try {
        const response = await fetch('/api/v1/tasks');
        const result = await response.json();
        if (result.success && result.data) {
            result.data.forEach(task => {
                if (!tasks.has(task.taskId)) {
                    createTaskNode(task.taskId, task.taskType, task.priority);
                }
                const existingTask = tasks.get(task.taskId);
                if (existingTask) {
                    existingTask.progress = task.progress;
                    existingTask.status = task.status;
                    if (task.workerId) {
                        existingTask.workerId = task.workerId;
                        animateTaskToWorker(task.taskId, task.workerId);
                    }
                }
            });
            updateTaskList();
        }
    } catch (e) {
        console.error('Failed to fetch tasks:', e);
    }
}

function startPeriodicRefresh() {
    fetchWorkerStatus();
    fetchAllTasks();

    setInterval(() => {
        const now = Date.now();
        if (now - lastRefresh >= 5000) {
            document.getElementById('refreshIndicator').classList.add('active');
            document.getElementById('refreshIndicator').textContent = '自动刷新: 刷新中...';

            fetchWorkerStatus();
            fetchAllTasks();

            lastRefresh = now;
            setTimeout(() => {
                document.getElementById('refreshIndicator').classList.remove('active');
                document.getElementById('refreshIndicator').textContent = '自动刷新: 每5秒';
            }, 500);
        }
    }, 1000);
}

async function showTaskLogs(taskId) {
    const modal = document.getElementById('logModal');
    const content = document.getElementById('logContent');

    content.innerHTML = '<div style="text-align: center; padding: 20px;">加载中...</div>';
    modal.classList.add('show');

    try {
        const response = await fetch(`/api/v1/task/logs/${taskId}`);
        const result = await response.json();

        if (result.success && result.data) {
            const { task, logs } = result.data;
            let html = `<div style="margin-bottom: 15px; padding: 10px; background: rgba(255,255,255,0.1); border-radius: 5px;">
                <strong>任务ID:</strong> ${task.taskId}<br>
                <strong>任务类型:</strong> ${task.taskType}<br>
                <strong>当前状态:</strong> ${task.status}<br>
                <strong>进度:</strong> ${task.progress}%
            </div>`;

            if (logs && logs.length > 0) {
                html += logs.map(log => {
                    const time = new Date(log.timestamp).toLocaleString('zh-CN');
                    return `<div class="log-entry ${log.level}">
                        <span class="log-time">${time}</span><br>
                        [${log.level}] ${log.message}
                    </div>`;
                }).join('');
            } else {
                html += '<div style="text-align: center; padding: 20px; color: #888;">暂无日志记录</div>';
            }

            content.innerHTML = html;
        } else {
            content.innerHTML = '<div style="text-align: center; padding: 20px; color: #f44336;">加载日志失败</div>';
        }
    } catch (e) {
        console.error('Failed to fetch task logs:', e);
        content.innerHTML = '<div style="text-align: center; padding: 20px; color: #f44336;">加载日志失败</div>';
    }
}

function closeLogModal() {
    document.getElementById('logModal').classList.remove('show');
}

async function submitTask() {
    const taskType = document.getElementById('taskType').value;
    const payload = document.getElementById('payload').value;
    const priority = document.getElementById('priority').value;

    try {
        const response = await fetch('/api/v1/task/submit', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ taskType, payload, priority })
        });
        const result = await response.json();
        if (result.success) {
            console.log('Task submitted:', result.taskId);
        }
    } catch (e) {
        console.error('Submit error:', e);
    }
}

async function submitMultipleTasks() {
    const priorities = ['high', 'medium', 'low'];
    for (let i = 0; i < 5; i++) {
        document.getElementById('priority').value = priorities[i % 3];
        await submitTask();
        await new Promise(r => setTimeout(r, 200));
    }
}

function animate() {
    requestAnimationFrame(animate);

    const time = Date.now() * 0.001;
    taskNodes.forEach((node, i) => {
        node.rotation.y = time + i;
        node.position.y += Math.sin(time * 2 + i) * 0.002;
    });

    workerNodes.forEach((worker, i) => {
        worker.rotation.y = time * 0.5;
    });

    schedulerNode.rotation.y = time * 0.3;

    controls.update();
    renderer.render(scene, camera);
}

document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
        closeLogModal();
    }
});

init();
