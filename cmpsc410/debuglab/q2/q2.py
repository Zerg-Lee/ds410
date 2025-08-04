from mrjob.job import MRJob   

class stateInformation(MRJob):  
    def mapper(self,key,line):
        """ 
        This mapper expects the following information as input:
          key: unknow and do not need it
          value: data line
        and its goal is to yield
        state, [city,population, len(zip_codes)]
        """
        stateInformation_data_raw= line.split("\t")
        stateInformation_data_list = []
        for stateInformation_chunk in stateInformation_data_raw :
            stateInformation_data_list.append(stateInformation_chunk)
        if len(stateInformation_data_list) == 7:
            """find out the line that not have data"""
            if stateInformation_data_list[0] != "City":
                if(stateInformation_data_list[2]!=""):
                    state = stateInformation_data_list[2]
                    population = stateInformation_data_list[4]
                    zip_codes = stateInformation_data_list[5].split(" ")
                    zip_codes_list =[]
                    for zip_code in zip_codes:
                        zip_codes_list.append(zip_code)
                    yield (state, [int(population), len(zip_codes_list)])
    def reducer(self, state, values):
        """ This reduce expects the following information as input:
          key: the state
          value: [city,population, len(zip_codes)]
        and its goal is to yield  each state, the number of cities it has,                     the total population in the state,                                                     and the maximum number of zip codes that appear in a city (in the state) """
        num_cities = 0
        population_of_state = 0
        max_zip_codes = 0
        for datas in values:
            num_cities += 1
            population_of_state += datas[0]
            max_zip_codes = max(max_zip_codes, datas[1])
        yield (state, [num_cities, population_of_state, max_zip_codes])

if __name__ == '__main__':
    stateInformation.run()

### Bugs detected and fixed ###
# 1. fix the all name that in style
# 2. fix the list format of mapper yield data
# 3. fix the list format of reducer yield data
# 4. fix the notes
# 5. change gen to list
# 6. kick out the useless line
