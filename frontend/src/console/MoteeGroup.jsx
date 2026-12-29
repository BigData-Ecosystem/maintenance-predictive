import TaskGroup from "./TaskGroup.jsx";

// Groupe de tâches du rôle « motee » dans la console pipeline.
export default function MoteeGroup(props) {
  return <TaskGroup {...props} icon="fa-bolt" />;
}
