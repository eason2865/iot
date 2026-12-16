import { createApp } from "vue";
import App from "./App.vue";
import "./style.css";
import { locale, tr } from "./i18n";
document.documentElement.lang = locale;
document.title = tr("设备运维控制台") + " · IoT Console";
createApp(App).mount("#app");
