<template>
  <div class="app-shell">
    <aside class="app-side">
      <h1 class="app-title">租约调度网关</h1>
      <nav class="nav-list">
        <RouterLink v-for="item in navItems" :key="item.path" :to="item.path" class="nav-item">
          {{ item.label }}
        </RouterLink>
      </nav>
    </aside>
    <main class="app-main">
      <header class="app-head">
        <span class="head-desc">接收执行请求，按任务类型分配带过期时间的租约并核对抗体回执与超时回收。</span>
      </header>
      <RouterView :key="$route.path" />
    </main>
  </div>
</template>

<script setup lang="ts">
const navItems = [{ label: "运营概览", path: "/" }, { label: "接收端点", path: "/endpoint" }, { label: "租约分配", path: "/lease" }, { label: "回执核验", path: "/callback" }, { label: "超时回收", path: "/timeout" }, { label: "队列管理", path: "/queue" }, { label: "重试策略", path: "/retry" }, { label: "流量控制", path: "/throttle" }, { label: "执行器状态", path: "/worker" }, { label: "失联移交回执", path: "/handover" }, { label: "接管指令", path: "/instruction" }, { label: "路由规则", path: "/routing" }, { label: "审计日志", path: "/audit" }, { label: "黑名单", path: "/blacklist" }, { label: "配额配置", path: "/quota" }, { label: "定时任务", path: "/schedule" }, { label: "依赖检查", path: "/dependency" }, { label: "优雅停服", path: "/drain" }, { label: "告警规则", path: "/alert" }, { label: "检查点", path: "/checkpoint" }, { label: "死信队列", path: "/deadletter" }, { label: "命名空间", path: "/namespace" }, { label: "熔断规则", path: "/circuit" }]
</script>
