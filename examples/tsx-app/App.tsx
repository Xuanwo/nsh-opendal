import { mount, Text, View } from "nsh";
import { OpenDAL } from "nsh-opendal";

const services = OpenDAL.availableServices().join(",");

mount(() => (
  <View>
    <Text>{services}</Text>
  </View>
));
